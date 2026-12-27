const { test } = require('node:test');
const assert = require('node:assert/strict');
const { decodeEvent, processEvent } = require('./events');
const { createMetrics } = require('./metrics');

function record(op, table = 'customers') {
  const row = { id: 1, name: 'Alice' };
  const value = op === null ? null : Buffer.from(JSON.stringify({
    before: ['u', 'd'].includes(op) ? row : null,
    after: op === 'd' ? null : row,
    source: { db: 'shop', table },
    op
  }));
  return { topic: `cdc.shop.${table}`, partition: 0, message: { value, key: Buffer.from('{"id":1}'), offset: '10' } };
}

for (const [op, operation] of [['c', 'insert'], ['u', 'update'], ['d', 'delete']]) {
  test(`logs ${operation} and increments its table counter`, async () => {
    const { counter, registry } = createMetrics();
    const logs = [];
    const input = record(op, 'orders');
    await processEvent(input, counter, async (level, event) => logs.push({ level, ...event }));
    assert.equal(logs.length, 1);
    assert.equal(logs[0].level, 'info');
    assert.equal(logs[0].operation, operation);
    assert.equal(logs[0].table, 'orders');
    assert.equal(logs[0].message, input.message.value.toString());
    assert.equal(logs[0].offset, '10');
    assert.equal(logs[0].key, '{"id":1}');
    assert.match(await registry.metrics(), new RegExp(`cdc_events_total\\{table="orders",operation="${operation}"\\} 1`));
  });
}

test('initial snapshot is logged without increasing change counters', async () => {
  const { counter, registry } = createMetrics();
  const before = await registry.metrics();
  const logs = [];
  await processEvent(record('r'), counter, async (level, event) => logs.push(event));
  assert.equal(logs[0].operation, 'snapshot');
  assert.equal(await registry.metrics(), before);
});

test('tombstone is ignored', async () => {
  const { counter, registry } = createMetrics();
  const before = await registry.metrics();
  assert.equal(decodeEvent(record(null)), null);
  await processEvent(record(null), counter, async () => assert.fail('tombstone must not be logged as CDC'));
  assert.equal(await registry.metrics(), before);
});

test('invalid message and unsupported operations are logged as warnings', async () => {
  const { counter, registry } = createMetrics();
  const before = await registry.metrics();
  const logs = [];
  const badJson = record('c');
  badJson.message.value = Buffer.from('{');
  for (const input of [badJson, record('x'), record('c', 'unknown')]) {
    await processEvent(input, counter, async (level, event) => logs.push({ level, ...event }));
  }
  assert.equal(logs.length, 3);
  assert.ok(logs.every(log => log.level === 'warn'));
  assert.equal(await registry.metrics(), before);
});

test('logging failure does not increment the counter', async () => {
  const { counter, registry } = createMetrics();
  const before = await registry.metrics();
  await assert.rejects(processEvent(record('c'), counter, async () => { throw new Error('disk full'); }), /disk full/);
  assert.equal(await registry.metrics(), before);
});

test('all six counter label combinations start at zero', async () => {
  const { registry } = createMetrics();
  const lines = (await registry.metrics()).split('\n').filter(line => line.startsWith('cdc_events_total{'));
  assert.equal(lines.length, 6);
  assert.ok(lines.every(line => line.endsWith(' 0')));
});
