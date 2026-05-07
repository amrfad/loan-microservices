FROM node:18

WORKDIR /app/services/audit

# Copy package files first for better layer caching
COPY services/audit/package*.json ./

RUN npm install
RUN npm install -D @types/express @types/node

# Copy source code and libs
COPY services/audit/ ./
COPY libs/ ./libs/

RUN npm run build

CMD ["node", "dist/src/main.js"]