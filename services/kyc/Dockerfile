FROM node:18-alpine

WORKDIR /app

# Copy package files from kyc service
COPY services/kyc/package*.json ./
RUN npm install

# Copy source code and libs
COPY services/kyc/ ./
COPY libs/ ./libs/

RUN npm run build

CMD ["node", "dist/src/main.js"]
