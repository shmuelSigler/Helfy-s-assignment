const http = require('node:http');
const { appendFile } = require('node:fs/promises');
const { Kafka, logLevel } = require('kafkajs');
const { tables, processEvent } = require('./events');
const { createMetrics } = require('./metrics');

const logFile = process.env.LOG_FILE || '/app/logs/events.jsonl';
const brokers = (process.env.KAFKA_BROKERS || 'kafka:9092').split(',');
const { registry, counter } = createMetrics();

async function log(level, fields) {
  const line = JSON.stringify({ timestamp: new Date().toISOString(), level, type: 'application', ...fields });
  console.log(line);
  await appendFile(logFile, `${line}\n`);
}

const kafka = new Kafka({ clientId: 'cdc-consumer', brokers, logLevel: logLevel.NOTHING });
const consumer = kafka.consumer({ groupId: 'shop-events' });
const server = http.createServer(async (req, res) => {
  if (req.url !== '/metrics') {
    res.writeHead(404).end();
    return;
  }
  try {
    const metrics = await registry.metrics();
    res.writeHead(200, { 'Content-Type': registry.contentType }).end(metrics);
  } catch (error) {
    res.writeHead(500).end(error.message);
  }
});

let stopping = false;
async function stop(exitCode = 0) {
  if (stopping) return;
  stopping = true;
  process.exitCode = exitCode;
  try {
    await consumer.disconnect();
  } finally {
    server.close();
  }
}

async function fail(error) {
  process.exitCode = 1;
  try {
    await log('error', { message: error.message });
  } catch {
    // The log function already wrote to stdout if the log volume is unavailable.
  }
  await stop(1).catch(() => { process.exitCode = 1; });
}

consumer.on(consumer.events.CRASH, ({ payload }) => {
  log('error', { message: payload.error.message, restarting: payload.restart }).catch(fail);
  if (!payload.restart) stop(1).catch(fail);
});

process.on('SIGTERM', () => stop().catch(fail));
process.on('SIGINT', () => stop().catch(fail));
server.on('error', fail);

async function start() {
  server.listen(65530, '0.0.0.0');
  await consumer.connect();
  await consumer.subscribe({ topics: tables.map(table => `cdc.shop.${table}`), fromBeginning: true });
  await consumer.run({ eachMessage: record => processEvent(record, counter, log) });
  await log('info', { message: 'Consumer started' });
}

start().catch(fail);
