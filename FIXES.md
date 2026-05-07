# Dokumentasi Perubahan - Loan Microservices

## Ringkasan
Perubahan dilakukan untuk membuat sistem bisa berjalan di lingkungan Docker lokal (Windows + Docker Desktop). Masalah utama bukan pada logika bisnis, tapi pada **konfigurasi infrastruktur, TypeScript compilation, dan pola konsumsi Kafka**.

---

## 1. Docker Compose (`docker-compose.yml`)

### Masalah:
- Beberapa service tidak ada di network yang sama
- `audit` service menggunakan `image:` alih-alih `build:`
- Database tidak ada di `app-network`

### Perubahan:
```yaml
# SEBELUM: audit pakai image
  audit:
    image: loan-microservices-audit:latest  # ❌ Salah, image tidak ada

# SESUDAH: audit pakai build
  audit:
    build:
      context: .
      dockerfile: services/audit/Dockerfile  # ✅ Build dari Dockerfile

# TAMBAH networks ke SEMUA service termasuk database:
    networks:
      - app-network

# HAPUS field obsolete:
# version: "3.8"  # ❌ Tidak perlu di Compose V2
```

### Alasan:
- Semua container harus di **network yang sama** agar bisa saling panggil via service name (e.g., `kafka:9092`, `loan-core:3000`)
- `image:` gagal karena image tidak ada di lokal registry

---

## 2. Dockerfile per Service

### Masalah:
- `COPY . .` menyalin seluruh root folder, menyebabkan build context besar dan path salah
- Tidak ada `npm run build` untuk service yang butuh transpilasi TypeScript

### Perubahan (contoh untuk `kyc`):
```dockerfile
# SEBELUM:
COPY . .              # ❌ Salin semua file, path jadi salah
RUN npm run build      # ❌ Gagal karena struktur tidak sesuai

# SESUDAH:
COPY services/kyc/package*.json ./     # ✅ Copy package.json dulu (cache layer)
RUN npm install
COPY services/kyc/ ./                  # ✅ Copy source code service saja
COPY libs/ ./libs/                     # ✅ Copy shared libs
RUN npm run build                       # ✅ Build TypeScript
```

### Alasan:
- Docker build context harus spesifik agar dependency (`libs/`) ter-copy dengan benar
- TypeScript perlu di-build ke JavaScript sebelum dijalankan

---

## 3. TypeScript Configuration (`tsconfig.json`)

### Masalah:
- Path alias `@libs/kafka` tidak dikenali
- File di `libs/` tidak termasuk dalam compilation

### Perubahan:
```json
{
  "compilerOptions": {
    "baseUrl": ".",
    "paths": {
      "@libs/kafka": ["./libs/kafka/src/kafka.provider"]  // ✅ Alias path
    }
  },
  "include": [
    "src/**/*",
    "libs/kafka/src/**/*"  // ✅ Include shared libs
  ]
}
```

### Alasan:
- Service perlu import dari `libs/kafka/src/kafka.provider`
- TypeScript strict mode butuh path mapping yang eksplisit

---

## 4. Retry Logic di Semua Service (`kyc`, `credit`, `risk`, `blacklist`, `audit`)

### Masalah:
- Service crash jika Kafka belum siap saat startup
- Tidak ada penanganan error yang robust

### Perubahan:
```typescript
// SEBELUM:
async function bootstrap() {
  const kafka = createKafkaClient([process.env.KAFKA_BROKER || 'kafka:9092']);
  const consumer = kafka.consumer({ groupId: 'kyc-group' });
  await consumer.connect();  // ❌ Crash jika Kafka belum ready
  // ...
}

// SESUDAH:
const SLEEP_BETWEEN_RETRIES_MS = 5000;

async function bootstrap() {
  while (true) {  // ✅ Retry loop
    try {
      const kafka = createKafkaClient([process.env.KAFKA_BROKER || 'kafka:9092']);
      const consumer = kafka.consumer({ groupId: 'kyc-group' });
      await consumer.connect();
      // ...
      break;  // ✅ Exit loop jika sukses
    } catch (err) {
      const errorMessage = err instanceof Error ? err.message : String(err);
      console.error('KYC service error, retrying in', SLEEP_BETWEEN_RETRIES_MS, 'ms:', errorMessage);
      await new Promise(resolve => setTimeout(resolve, SLEEP_BETWEEN_RETRIES_MS));
    }
  }
}
```

### Alasan:
- Kafka mungkin belum siap saat container start (race condition)
- `while(true)` dengan delay memberikan waktu untuk Kafka startup

---

## 5. LoanSaga - Perubahan Paling Krusial

### Masalah Arsitektur:
Original `waitForEvent()` membuat **consumer group baru setiap kali** (`saga-waiter-${uuid()}`):

```typescript
// SEBELUM - Pendekatan yang SALAH:
private async waitForEvent(topic: string, applicationId: string, timeoutMs = 120000) {
  const groupId = `saga-waiter-${uuid()}`;  // ❌ Group baru setiap panggil
  const consumer = await createConsumer(kafka, groupId);
  await consumer.subscribe({ topic, fromBeginning: false });
  // ❌ Jika event sudah lewat sebelum consumer subscribe, event tidak akan diterima
  // ❌ Consumer group baru mulai dari latest offset secara default
}
```

### Solusi - Persistent Consumer:
```typescript
// SESUDAH - Pendekatan yang BENAR:
export class LoanSaga implements OnModuleInit {
  private persistentConsumer!: Consumer;
  private pendingEvents: Map<string, { resolve: Function; reject: Function }> = new Map();

  async onModuleInit() {
    // ✅ Satu consumer untuk semua event
    this.persistentConsumer = await createConsumer(kafka, 'loan-core-saga-listener');
    await this.persistentConsumer.subscribe({ topic: 'kyc.completed', fromBeginning: false });
    await this.persistentConsumer.subscribe({ topic: 'credit.checked', fromBeginning: false });
    // ... subscribe semua topic
    
    await this.persistentConsumer.run({
      eachMessage: async ({ topic, message }) => {
        const key = message.key?.toString();
        const pending = this.pendingEvents.get(key);
        if (pending) {
          // ✅ Resolve promise yang sedang menunggu
          const payload = JSON.parse(message.value!.toString());
          pending.resolve(payload);
          this.pendingEvents.delete(key);
        }
      }
    });
  }

  private async waitForEvent(topic: string, applicationId: string, timeoutMs = 120000) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingEvents.delete(applicationId);
        reject(new Error(`Timeout waiting for ${topic}`));
      }, timeoutMs);
      
      // ✅ Daftarkan promise ke Map
      this.pendingEvents.set(applicationId, {
        resolve: (value: any) => { clearTimeout(timer); resolve(value); },
        reject: (err: any) => { clearTimeout(timer); reject(err); }
      });
    });
  }
}
```

### Alasan Perubahan:
1. **Consumer group baru = offset baru**: Kafka akan mulai baca dari offset terbaru, event yang sudah lewat tidak akan diterima
2. **Persistent consumer**: Berjalan terus, mendengarkan semua event, dan mencocokan berdasarkan `applicationId`
3. **Map-based promise resolution**: Lebih efisien dan stabil untuk pola request-response

---

## 6. TypeScript Error Fixes

### Masalah:
- `err` bertipe `unknown` di catch block (TypeScript strict)
- `message.value` bisa `null`

### Perubahan:
```typescript
// SEBELUM:
catch (err) {
  console.error(err.message);  // ❌ err.message tidak aman, err bertipe unknown
}

// SESUDAH:
catch (err) {
  const errorMessage = err instanceof Error ? err.message : String(err);  // ✅ Type guard
  console.error(errorMessage);
}

// Null check:
if (!message.value) return;  // ✅ Cek null
const payload = JSON.parse(message.value.toString());
```

---

## 7. Loan-Core Dependencies

### Perubahan:
```json
// package.json
{
  "dependencies": {
    "@nestjs/platform-express": "^10.0.0"  // ✅ Tambah dependency yang hilang
  }
}
```
