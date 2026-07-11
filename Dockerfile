FROM node:22-slim
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev
COPY src ./src
COPY sql ./sql
# Default command runs the ingestion+candle engine. Override to `npm run api`
# in the API service (see docker-compose.yml).
CMD ["node", "src/index.js"]
