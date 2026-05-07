FROM node:18-alpine

WORKDIR /app

# Copy package files from blacklist service
COPY services/blacklist/package*.json ./
RUN npm install

# Copy source code and libs
COPY services/blacklist/ ./
COPY libs/ ./libs/

RUN npm run build

CMD ["node", "dist/src/main.js"]
