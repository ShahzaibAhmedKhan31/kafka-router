const Redis = require('ioredis');
const config = require('../config');
const {
  setRedisConnected,
  setRedisDisconnected,
  setRedisRetrying
} = require('../state');

let redisClient = null;

function createRedisClient() {
  const options = {
    host: config.redis.host,
    port: config.redis.port,
    retryStrategy(times) {
      setRedisRetrying();
      console.log(`[Redis] Retry attempt ${times} - retrying in ${config.redis.retryIntervalMs}ms`);
      return config.redis.retryIntervalMs;
    },
    maxRetriesPerRequest: null,
    lazyConnect: true
  };

  if (config.redis.password) {
    options.password = config.redis.password;
  }

  redisClient = new Redis(options);
}

function registerEventListeners() {
  redisClient.on('ready', () => {
    setRedisConnected();
    console.log('[Redis] Connected and ready');
  });

  redisClient.on('error', (err) => {
    console.error('[Redis] Error:', err.message);
  });

  redisClient.on('close', () => {
    setRedisDisconnected();
    console.log('[Redis] Connection closed');
  });
}

async function connectRedis() {
  createRedisClient();
  registerEventListeners();

  try {
    await redisClient.connect();
  } catch (err) {
    console.error('[Redis] Initial connection failed:', err.message);
    // ioredis retryStrategy will keep retrying automatically
  }
}

function getRedisClient() {
  return redisClient;
}

module.exports = {
  connectRedis,
  getRedisClient
};