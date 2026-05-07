FROM node:18-alpine

# Builder stage
WORKDIR /app

# Copy package files from loan-core
COPY services/loan-core/package*.json ./
RUN npm install

# Copy source code
COPY services/loan-core/ ./

RUN npm run build

EXPOSE 3000
CMD ["node", "dist/main.js"]
