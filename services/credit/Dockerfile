FROM node:18-alpine

WORKDIR /app

# Copy package files from credit service
COPY services/credit/package*.json ./
RUN npm install

# Copy source code and libs
COPY services/credit/ ./
COPY libs/ ./libs/

RUN npm run build

CMD ["node", "dist/src/main.js"]
