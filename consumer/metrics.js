const { Counter, Registry } = require('@prometheus-io/client');
const { tables } = require('./events');

function createMetrics() {
  const registry = new Registry();
  const counter = new Counter({
    name: 'cdc_events_total',
    help: 'Database change events processed by the consumer',
    labelNames: ['table', 'operation'],
    registers: [registry]
  });

  for (const table of tables) {
    for (const operation of ['insert', 'update', 'delete']) {
      counter.inc({ table, operation }, 0);
    }
  }
  return { registry, counter };
}

module.exports = { createMetrics };
