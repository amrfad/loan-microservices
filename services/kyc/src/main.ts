import { createKafkaClient } from '../libs/kafka/src/kafka.provider';

const SLEEP_BETWEEN_RETRIES_MS = 5000;

async function bootstrap() {
  while (true) {
    try {
      const kafka = createKafkaClient([process.env.KAFKA_BROKER || 'kafka:9092']);
      const consumer = kafka.consumer({ groupId: 'kyc-group' });
      const producer = kafka.producer();
      await consumer.connect();
      await producer.connect();
      await consumer.subscribe({ topic: 'loan.requested', fromBeginning: false });
      console.log('KYC service subscribed to loan.requested');
      await consumer.run({
        eachMessage: async ({ message }) => {
          if (!message.value) return;
          const payload = JSON.parse(message.value.toString());
          console.log('KYC received loan.requested:', payload.applicationId);
          // fake KYC logic (replace with real KYC)
          const result = { applicationId: payload.applicationId, userId: payload.userId, kycStatus: 'PASSED', checkedAt: new Date().toISOString() };
          await producer.send({ topic: 'kyc.completed', messages: [{ key: payload.applicationId, value: JSON.stringify(result) }]});
          console.log('KYC emitted kyc.completed for', payload.applicationId);
        }
      });
      break; // exit loop if consumer.run() exits normally
    } catch (err) {
      const errorMessage = err instanceof Error ? err.message : String(err);
      console.error('KYC service error, retrying in', SLEEP_BETWEEN_RETRIES_MS, 'ms:', errorMessage);
      await new Promise(resolve => setTimeout(resolve, SLEEP_BETWEEN_RETRIES_MS));
    }
  }
}

bootstrap().catch(err => {
  console.error('KYC service failed permanently', err);
  process.exit(1);
});
