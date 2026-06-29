const config = require('../config');
const { getKafkaProducer, reconnectKafka } = require('../connections/kafka');
const {
  readFromStream,
  deleteFromStream,
  moveToDLQ,
  getStreamLength
} = require('../streams');
const {
  getState,
  setStreamPending,
  incrementDLQ,
  setKafkaDisconnected
} = require('../state');

const POLL_INTERVAL_MS = 2000;

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function createDispatcher(env) {
  const streamName = env === 'dev'
    ? config.streams.dev
    : config.streams.prod;

  let isReconnecting = false;

  async function publishToKafka(event) {
    const producer = getKafkaProducer(env);

    await producer.send({
      topic: event.eventType,
      messages: [
        {
          key: event.eventId,
          value: JSON.stringify(event)
        }
      ]
    });
  }

  async function handleReconnection() {
    if (isReconnecting) return;

    isReconnecting = true;
    setKafkaDisconnected(env);

    try {
      await reconnectKafka(env);
    } catch (err) {
      console.error(`[Dispatcher-${env}] Reconnection failed: ${err.message}`);
    }

    isReconnecting = false;
  }

  async function processEvent(entry) {
    const { entryId, data } = entry;
    let attempts = 0;

    while (attempts < config.kafka.maxRetry) {
      try {
        const state = getState();
        if (state.kafka[env].status !== 'connected') {
          console.log(`[Dispatcher-${env}] Kafka not connected. Waiting...`);
          handleReconnection();
          await sleep(config.redis.retryIntervalMs);
          attempts++;
          continue;
        }

        await publishToKafka(data);
        await deleteFromStream(streamName, entryId);

        console.log(`[Dispatcher-${env}] Event ${data.eventId} published and removed from stream`);
        return true;

      } catch (err) {
        attempts++;
        console.error(`[Dispatcher-${env}] Attempt ${attempts}/${config.kafka.maxRetry} failed for ${data.eventId}: ${err.message}`);

        handleReconnection();

        if (attempts < config.kafka.maxRetry) {
          await sleep(config.redis.retryIntervalMs);
        }
      }
    }

    console.error(`[Dispatcher-${env}] Event ${data.eventId} moved to DLQ after ${config.kafka.maxRetry} attempts`);
    await moveToDLQ(env, entryId, data, `Failed after ${config.kafka.maxRetry} attempts`);
    incrementDLQ(env);

    return false;
  }

  async function start() {
    console.log(`[Dispatcher-${env}] Started. Polling every ${POLL_INTERVAL_MS}ms`);

    while (true) {
      try {
        const state = getState();
        if (state.redis.status !== 'connected') {
          await sleep(POLL_INTERVAL_MS);
          continue;
        }

        const pendingCount = await getStreamLength(streamName);
        setStreamPending(env, pendingCount);

        const entries = await readFromStream(streamName, 1);

        if (entries.length === 0) {
          await sleep(POLL_INTERVAL_MS);
          continue;
        }

        await processEvent(entries[0]);

      } catch (err) {
        console.error(`[Dispatcher-${env}] Error: ${err.message}`);
        await sleep(POLL_INTERVAL_MS);
      }
    }
  }

  return { start };
}

module.exports = { createDispatcher };