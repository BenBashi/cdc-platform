const http = require('node:http');
const { Kafka, logLevel } = require('@confluentinc/kafka-javascript').KafkaJS;
const client = require('prom-client');

const BROKERS = (process.env.KAFKA_BROKERS || 'kafka:9092').split(',');
const METRICS_PORT = 65530;
const OPERATIONS = { c: 'insert', u: 'update', d: 'delete', r: 'snapshot' };

// The counter
const eventsCounter = new client.Counter({
  name: 'cdc_events_total',
  help: 'CDC events consumed from Kafka',
  labelNames: ['table', 'operation'],
});

// Start every series at 0
for (const table of ['customers', 'orders']) {
  for (const operation of ['insert', 'update', 'delete']) {
    eventsCounter.inc({ table, operation }, 0);
  }
}

// The /metrics endpoint
const server = http.createServer(async (req, res) => {
  if (req.url !== '/metrics') {
    res.writeHead(404).end();
    return;
  }
  res.setHeader('Content-Type', client.register.contentType);
  res.end(await client.register.metrics());
});

// The Kafka consumer
const kafka = new Kafka({
  kafkaJS: { clientId: 'cdc-consumer', brokers: BROKERS, logLevel: logLevel.ERROR },
  'topic.metadata.refresh.interval.ms': 10000,
});
const consumer = kafka.consumer({
  kafkaJS: { groupId: 'cdc-consumer', fromBeginning: true },
});

// Message handler
async function handleMessage({ message }) {
  if (!message.value) return; // tombstone after a delete

  const event = JSON.parse(message.value.toString());
  const table = event.source.table;
  const operation = OPERATIONS[event.op] || event.op;

  console.log(JSON.stringify({
    timestamp: new Date(event.ts_ms).toISOString(),
    type: 'cdc_event',
    database: event.source.db,
    table,
    operation,
    before: event.before,
    after: event.after,
  }));

  eventsCounter.inc({ table, operation });
}

// Main function
async function main() {
  server.listen(METRICS_PORT);
  await consumer.connect();
  await consumer.subscribe({ topics: ['cdc.shop.customers', 'cdc.shop.orders'] });
  await consumer.run({ eachMessage: handleMessage });
}

// 5. Clean shutdown
async function shutdown() {
  await consumer.disconnect();
  process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

main().catch((err) => {
  console.error(err);
  process.exit(1);
});