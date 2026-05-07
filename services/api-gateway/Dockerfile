# ======================
# 1. BUILD STAGE
# ======================
FROM node:18-alpine AS builder

WORKDIR /app

# Copy package files from api-gateway
COPY services/api-gateway/package*.json ./
RUN npm install

# Copy source code
COPY services/api-gateway/ ./
RUN npm run build   # 🔥 ini yang bikin dist/

# ======================
# 2. RUNTIME STAGE
# ======================
FROM node:18-alpine

WORKDIR /app

COPY services/api-gateway/package*.json ./
RUN npm install --only=production

COPY --from=builder /app/dist ./dist

CMD ["node", "dist/main.js"]