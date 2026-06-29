const express = require('express');
const router = express.Router();
const { getState } = require('../state');

router.get('/health', (req, res) => {
  const state = getState();

  const isHealthy =
    state.redis.status === 'connected' &&
    state.kafka.dev.status === 'connected' &&
    state.kafka.prod.status === 'connected';

  const statusCode = isHealthy ? 200 : 503;

  res.status(statusCode).json({
    status: isHealthy ? 'healthy' : 'degraded',
    uptime: process.uptime(),
    timestamp: new Date().toISOString(),
    connections: {
      redis: state.redis,
      kafka: state.kafka
    },
    streams: state.streams,
    fallback: state.fallback
  });
});

module.exports = router;