process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1';

const { Kafka } = require('kafkajs');
const config = require('../config');
const {
  setKafkaConnected,
  setKafkaDisconnected,
  setKafkaRetrying
} = require('../state');

const kafkaClients = {
  dev: null,
  prod: null
};

const kafkaProducers = {
  dev: null,
  prod: null
};

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function attemptConnection(env) {
  const producer = kafkaProducers[env];
  const client = kafkaClients[env];

  while (true) {
    try {
      setKafkaRetrying(env);
      console.log(`[Kafka-${env}] Attempting to connect...`);

      await producer.connect();

      // Verify broker is truly reachable
      const admin = client.admin();
      await admin.connect();
      await admin.listTopics();
      await admin.disconnect();

      // Only mark as connected after successful verification
      setKafkaConnected(env);
      console.log(`[Kafka-${env}] Broker verified and reachable`);
      return;

    } catch (err) {
      console.error(`[Kafka-${env}] Connection failed: ${err.message}`);

      try {
        await producer.disconnect();
      } catch (_) {
        // Ignore disconnect errors
      }

      console.log(`[Kafka-${env}] Will retry in ${config.redis.retryIntervalMs}ms`);
      await sleep(config.redis.retryIntervalMs);
    }
  }
}

async function connectKafka(env) {
  const brokerAddress = env === 'dev'
    ? config.kafka.dev.broker
    : config.kafka.prod.broker;

  const kafka = new Kafka({
    clientId: `kafka-router-${env}`,
    brokers: [brokerAddress],
    retry: {
      retries: 5,
      initialRetryTime: 1000
    }
  });

  kafkaClients[env] = kafka;

  const producer = kafka.producer();

  // We no longer trust CONNECT event for state
  producer.on(producer.events.DISCONNECT, () => {
    setKafkaDisconnected(env);
    console.log(`[Kafka-${env}] Producer disconnected`);
  });

  kafkaProducers[env] = producer;

  await attemptConnection(env);
}

async function reconnectKafka(env) {
  console.log(`[Kafka-${env}] Starting reconnection...`);
  await attemptConnection(env);
}

function getKafkaProducer(env) {
  return kafkaProducers[env];
}

module.exports = {
  connectKafka,
  reconnectKafka,
  getKafkaProducer
};