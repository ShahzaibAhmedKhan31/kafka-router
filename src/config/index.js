require('dotenv').config();
const path = require('path');

const config = {
  port: process.env.PORT || 3000,

  redis: {
    host: process.env.REDIS_HOST || '127.0.0.1',
    port: parseInt(process.env.REDIS_PORT) || 6379,
    password: process.env.REDIS_PASSWORD || null,
    retryIntervalMs: parseInt(process.env.REDIS_RETRY_INTERVAL_MS) || 5000
  },

  kafka: {
    dev: {
      broker: process.env.KAFKA_DEV_BROKER || 'localhost:9092'
    },
    prod: {
      broker: process.env.KAFKA_PROD_BROKER || 'localhost:9094'
    },
    maxRetry: parseInt(process.env.KAFKA_MAX_RETRY) || 5
  },

  streams: {
    dev: process.env.REDIS_DEV_STREAM || 'dev-stream',
    prod: process.env.REDIS_PROD_STREAM || 'prod-stream',
    devDlq: process.env.REDIS_DEV_DLQ || 'dev-dlq',
    prodDlq: process.env.REDIS_PROD_DLQ || 'prod-dlq'
  },

  fallback: {
    dir: path.resolve(process.env.FALLBACK_DIR || './data')
  }
};

module.exports = config;