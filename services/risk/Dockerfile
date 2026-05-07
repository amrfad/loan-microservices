FROM node:18-alpine

WORKDIR /app

# Copy package files from risk service
COPY services/risk/package*.json ./
RUN npm install

# Copy source code and libs
COPY services/risk/ ./
COPY libs/ ./libs/

RUN npm run build

CMD ["node", "dist/src/main.js"]
