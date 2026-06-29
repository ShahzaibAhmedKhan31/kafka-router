const { getState, setFallbackPending, setFallbackFlushing } = require('../state');
const { addToDevStream, addToProdStream } = require('../streams');
const { getEventFiles, readEvent, deleteEvent, getEventCount } = require('./fileStore');

const FLUSH_INTERVAL_MS = 3000;

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function flushOneEvent() {
  const files = getEventFiles();

  if (files.length === 0) {
    return false;
  }

  const fileName = files[0];
  const event = readEvent(fileName);

  // Write to both Redis streams
  const devId = await addToDevStream(event);
  const prodId = await addToProdStream(event);

  // Only delete file after both writes succeed
  deleteEvent(fileName);

  console.log(`[Flusher] Event ${event.eventId} flushed to Redis - dev: ${devId}, prod: ${prodId}`);

  return true;
}

async function startFlusher() {
  console.log(`[Flusher] Started. Checking every ${FLUSH_INTERVAL_MS}ms`);

  while (true) {
    try {
      const state = getState();

      // Update pending count
      const pendingCount = getEventCount();
      setFallbackPending(pendingCount);

      // Only flush if Redis is connected and there are events
      if (state.redis.status !== 'connected' || pendingCount === 0) {
        setFallbackFlushing(false);
        await sleep(FLUSH_INTERVAL_MS);
        continue;
      }

      setFallbackFlushing(true);
      console.log(`[Flusher] ${pendingCount} events to flush`);

      // Flush one event at a time to maintain FIFO
      const flushed = await flushOneEvent();

      if (!flushed) {
        setFallbackFlushing(false);
      }

      // Small delay between flushes to not overwhelm Redis
      await sleep(100);

    } catch (err) {
      console.error(`[Flusher] Error: ${err.message}`);
      setFallbackFlushing(false);
      await sleep(FLUSH_INTERVAL_MS);
    }
  }
}

module.exports = {
  startFlusher
};