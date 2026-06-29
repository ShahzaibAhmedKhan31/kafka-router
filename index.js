require('dotenv').config();
const express = require('express');
const config = require('./src/config');
const { connectRedis } = require('./src/connections/redis');
const { connectKafka } = require('./src/connections/kafka');
const healthRoute = require('./src/routes/healthRoute');
const ingressRoute = require('./src/routes/ingressRoute');
const { createDispatcher } = require('./src/dispatchers/dispatcher');
const { startFlusher } = require('./src/fallback/flusher');

const app = express();
app.use(express.json());

// Routes
app.use(healthRoute);
app.use(ingressRoute);

async function start() {
  await connectRedis();

  connectKafka('dev');
  connectKafka('prod');

  // Start dispatchers
  const devDispatcher = createDispatcher('dev');
  const prodDispatcher = createDispatcher('prod');

  devDispatcher.start();
  prodDispatcher.start();

  // Start fallback flusher
  startFlusher();

  app.listen(config.port, () => {
    console.log(`Kafka Router running on port ${config.port}`);
  });
}

start();