const express = require('express');
const router = express.Router();
const { getState } = require('../state');
const { addToDevStream, addToProdStream } = require('../streams');
const { writeEvent, hasEvents } = require('../fallback/fileStore');

router.post('/events', async (req, res) => {
  const event = req.body;

  if (!event || Object.keys(event).length === 0) {
    return res.status(400).json({
      success: false,
      message: 'Event body cannot be empty.'
    });
  }

  const state = getState();

  // Case 1: File system has pending events — must go to file system to preserve order
  if (hasEvents()) {
    const fileName = writeEvent(event);
    console.log(`[Ingress] Event ${event.eventId} stored in fallback (queue not empty) - ${fileName}`);

    return res.status(200).json({
      success: true,
      message: 'Event stored in fallback queue. Will be flushed to Redis when ready.',
      storage: 'fallback'
    });
  }

  // Case 2: Redis is down — go to file system
  if (state.redis.status !== 'connected') {
    const fileName = writeEvent(event);
    console.log(`[Ingress] Event ${event.eventId} stored in fallback (Redis down) - ${fileName}`);

    return res.status(200).json({
      success: true,
      message: 'Event stored in fallback queue. Redis is currently unavailable.',
      storage: 'fallback'
    });
  }

  // Case 3: Redis is up and no pending file system events — go directly to Redis
  try {
    const devEntryId = await addToDevStream(event);
    const prodEntryId = await addToProdStream(event);

    console.log(`[Ingress] Event ${event.eventId} routed - dev: ${devEntryId}, prod: ${prodEntryId}`);

    return res.status(200).json({
      success: true,
      message: 'Event routed to both streams.',
      eventId: event.eventId,
      storage: 'redis',
      streamEntryIds: {
        dev: devEntryId,
        prod: prodEntryId
      }
    });

  } catch (err) {
    // Redis write failed unexpectedly — fallback to file system
    console.error(`[Ingress] Redis write failed, falling back: ${err.message}`);

    const fileName = writeEvent(event);
    console.log(`[Ingress] Event ${event.eventId} stored in fallback (Redis error) - ${fileName}`);

    return res.status(200).json({
      success: true,
      message: 'Event stored in fallback queue due to Redis error.',
      storage: 'fallback'
    });
  }
});

module.exports = router;