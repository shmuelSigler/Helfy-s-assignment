const operations = { c: 'insert', u: 'update', d: 'delete', r: 'snapshot' };
const tables = ['customers', 'orders'];

function decodeEvent({ topic, partition, message }) {
  if (message.value === null) return null;

  const raw = message.value.toString();
  const event = JSON.parse(raw);
  const operation = Object.hasOwn(operations, event?.op) ? operations[event.op] : undefined;
  const table = event?.source?.table;

  if (!operation || !tables.includes(table) || event.source.db !== 'shop') {
    throw new Error('Unexpected CDC event');
  }

  return {
    type: 'cdc',
    database: event.source.db,
    table,
    operation,
    topic,
    partition,
    offset: message.offset,
    key: message.key?.toString() ?? null,
    message: raw
  };
}

async function processEvent(record, counter, log) {
  let event;
  try {
    event = decodeEvent(record);
  } catch (error) {
    await log('warn', {
      message: error.message,
      topic: record.topic,
      partition: record.partition,
      offset: record.message.offset
    });
    return;
  }

  if (!event) return;

  await log('info', event);
  if (event.operation !== 'snapshot') {
    counter.inc({ table: event.table, operation: event.operation });
  }
}

module.exports = { tables, decodeEvent, processEvent };
