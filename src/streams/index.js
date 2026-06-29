const { getRedisClient } = require('../connections/redis');
const config = require('../config');

// ─── Write to Stream ──────────────────────────────────────────────

async function addToStream(streamName, event) {
  const client = getRedisClient();

  const entryId = await client.xadd(
    streamName,
    '*',
    'data', JSON.stringify(event)
  );

  return entryId;
}

async function addToDevStream(event) {
  return addToStream(config.streams.dev, event);
}

async function addToProdStream(event) {
  return addToStream(config.streams.prod, event);
}

// ─── Read from Stream ─────────────────────────────────────────────

async function readFromStream(streamName, count = 1) {
  const client = getRedisClient();

  const results = await client.xrange(streamName, '-', '+', 'COUNT', count);

  if (!results || results.length === 0) {
    return [];
  }

  return results.map(([entryId, fields]) => {
    // fields is ['data', '{...json...}']
    const data = JSON.parse(fields[1]);
    return {
      entryId,
      data
    };
  });
}

// ─── Delete from Stream ───────────────────────────────────────────

async function deleteFromStream(streamName, entryId) {
  const client = getRedisClient();
  await client.xdel(streamName, entryId);
}

// ─── Move to DLQ ──────────────────────────────────────────────────

async function moveToDLQ(env, entryId, event, reason) {
  const dlqStream = env === 'dev'
    ? config.streams.devDlq
    : config.streams.prodDlq;

  const mainStream = env === 'dev'
    ? config.streams.dev
    : config.streams.prod;

  const client = getRedisClient();

  const dlqEntry = {
    originalEntryId: entryId,
    event: event,
    reason: reason,
    failedAt: new Date().toISOString()
  };

  await client.xadd(
    dlqStream,
    '*',
    'data', JSON.stringify(dlqEntry)
  );

  await client.xdel(mainStream, entryId);
}

// ─── Get Stream Length ────────────────────────────────────────────

async function getStreamLength(streamName) {
  const client = getRedisClient();
  const length = await client.xlen(streamName);
  return length;
}

module.exports = {
  addToDevStream,
  addToProdStream,
  readFromStream,
  deleteFromStream,
  moveToDLQ,
  getStreamLength
};