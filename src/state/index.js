const state = {
  redis: {
    status: 'disconnected',
    lastConnectedAt: null,
    lastDisconnectedAt: null,
    retryCount: 0
  },
  kafka: {
    dev: {
      status: 'disconnected',
      lastConnectedAt: null,
      lastDisconnectedAt: null,
      retryCount: 0
    },
    prod: {
      status: 'disconnected',
      lastConnectedAt: null,
      lastDisconnectedAt: null,
      retryCount: 0
    }
  },
  streams: {
    dev: {
      pending: 0,
      dlqCount: 0
    },
    prod: {
      pending: 0,
      dlqCount: 0
    }
  },
  fallback: {
    pendingEvents: 0,
    isFlushing: false
  }
};

// ─── Redis State Updates ──────────────────────────────────────────

function setRedisConnected() {
  state.redis.status = 'connected';
  state.redis.lastConnectedAt = new Date().toISOString();
  state.redis.retryCount = 0;
}

function setRedisDisconnected() {
  state.redis.status = 'disconnected';
  state.redis.lastDisconnectedAt = new Date().toISOString();
}

function setRedisRetrying() {
  state.redis.status = 'retrying';
  state.redis.retryCount += 1;
}

// ─── Kafka State Updates ──────────────────────────────────────────

function setKafkaConnected(env) {
  state.kafka[env].status = 'connected';
  state.kafka[env].lastConnectedAt = new Date().toISOString();
  state.kafka[env].retryCount = 0;
}

function setKafkaDisconnected(env) {
  state.kafka[env].status = 'disconnected';
  state.kafka[env].lastDisconnectedAt = new Date().toISOString();
}

function setKafkaRetrying(env) {
  state.kafka[env].status = 'retrying';
  state.kafka[env].retryCount += 1;
}

// ─── Stream State Updates ─────────────────────────────────────────

function setStreamPending(env, count) {
  state.streams[env].pending = count;
}

function incrementDLQ(env) {
  state.streams[env].dlqCount += 1;
}

// ─── Fallback State Updates ───────────────────────────────────────

function setFallbackPending(count) {
  state.fallback.pendingEvents = count;
}

function setFallbackFlushing(isFlushing) {
  state.fallback.isFlushing = isFlushing;
}

// ─── State Reader ─────────────────────────────────────────────────

function getState() {
  return state;
}

// ─── Exports ──────────────────────────────────────────────────────

module.exports = {
  getState,
  setRedisConnected,
  setRedisDisconnected,
  setRedisRetrying,
  setKafkaConnected,
  setKafkaDisconnected,
  setKafkaRetrying,
  setStreamPending,
  incrementDLQ,
  setFallbackPending,
  setFallbackFlushing
};