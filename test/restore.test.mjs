import assert from 'node:assert/strict';
import { cp, rename } from 'node:fs/promises';
import test from 'node:test';
import { openTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Zerobus } from 'zerobus-typescript';
import { fixture, row, key } from './helpers.mjs';

const changed = { code: 'TARGET_CHANGED' };
for (const format of ['iceberg', 'delta']) {
  test(format + ' rejects receipts and keeps new work pending after a same-ID restore', async (t) => {
    const { path, options, open, rows } = await fixture(t, format, { retries: 0 });
    const bus = await Zerobus.open(options);
    const first = await bus.ingest('orders', [row], key);
    await cp(path, path + '.backup', { recursive: true });
    const second = { idempotencyKey: 'next' };
    const input = [{ id: 2n, name: 'second' }];
    const latest = await bus.ingest('orders', input, second);
    await rename(path, path + '.current');
    await rename(path + '.backup', path);
    await assert.rejects(bus.getReceipt('orders', second.idempotencyKey), changed);

    // An external writer can reach the old Delta version on a different timeline.
    const table = format === 'delta' ? await openTable(path) : await LocalTable.open(path);
    await table.append([{ id: 42n, name: 'external' }]);
    await assert.rejects(bus.ingest('orders', input, second), changed);
    await assert.rejects(bus.getReceipt('orders', key.idempotencyKey), changed);
    const queued = { idempotencyKey: 'third' };
    const next = [{ id: 3n, name: 'pending' }];
    await assert.rejects(bus.ingest('orders', next, queued), changed);
    assert.equal(bus.stats().pendingRequests, 1);
    await assert.rejects(bus.close(), changed);
    await assert.rejects(Zerobus.open(options), changed);
    assert.deepEqual((await rows()).map((r) => r.id).sort(), [42n, row.id]);

    await rename(path, path + '.old');
    await rename(path + '.current', path);
    const resumed = await open();
    assert.deepEqual(await resumed.ingest('orders', [row], key), { ...first, duplicate: true });
    assert.deepEqual(await resumed.ingest('orders', input, second), { ...latest, duplicate: true });
    assert.equal((await resumed.ingest('orders', next, queued)).duplicate, true);
    assert.deepEqual((await rows()).map((r) => r.id).sort(), [2n, 3n, row.id]);
  });

  test(format + ' reopens coalesced receipts and detects a missing first commit', async (t) => {
    const { path, open, options } = await fixture(t, format);
    await cp(path, path + '.backup', { recursive: true });
    const bus = await open();
    const [a, b] = await Promise.all([
      bus.ingest('orders', [row], key),
      bus.ingest('orders', [row], { idempotencyKey: 'neighbor' }),
    ]);
    assert.equal(a.version, b.version);
    await bus.close();
    const resumed = await open();
    assert.equal((await resumed.getReceipt('orders', 'neighbor')).version, b.version);
    await resumed.close();
    await rename(path, path + '.current');
    await rename(path + '.backup', path);
    await assert.rejects(Zerobus.open(options), changed);
  });

  test(format + ' detects a checkpoint restored before a later acknowledged batch', async (t) => {
    const { open, options, rows } = await fixture(t, format);
    const first = await open();
    await first.ingest('orders', [row], key);
    await first.close();
    const saved = options.checkpoint + '.backup';
    await cp(options.checkpoint, saved);
    const second = await open();
    await second.ingest('orders', [{ id: 2n, name: 'second' }], { idempotencyKey: 'second' });
    await second.close();
    await assert.rejects(Zerobus.open({ ...options, checkpoint: saved }), changed);
    assert.deepEqual((await rows()).map((r) => r.id).sort(), [2n, row.id]);
  });
}

test('Delta verifies the original log after transaction expiry and later deletes', async (t) => {
  const { open, path, rows } = await fixture(t);
  const bus = await open();
  const receipt = await bus.ingest('orders', [row], key);
  await bus.close();
  const table = await (
    await openTable(path)
  ).setProperties({
    'delta.setTransactionRetentionDuration': 'interval 0 seconds',
  });
  await table.overwrite([]);
  const resumed = await open();
  assert.deepEqual(await resumed.ingest('orders', [row], key), { ...receipt, duplicate: true });
  assert.deepEqual(await rows(), []);
  await resumed.ingest('orders', [row], { idempotencyKey: 'new' });
  assert.deepEqual(await rows(), [row]);
});

test('Iceberg checks the recorded snapshot as well as the sequence', async (t) => {
  const { open, path } = await fixture(t, 'iceberg');
  const bus = await open();
  await bus.ingest('orders', [row], key);
  const table = await LocalTable.open(path);
  const stream = Object.keys(table.properties()).find((name) => name.startsWith('zerobus.'));
  const [sequence, snapshot] = table.properties()[stream].split(':');
  await table.updateProperties({ [stream]: sequence + ':' + (BigInt(snapshot) + 1n) });
  await assert.rejects(bus.getReceipt('orders', key.idempotencyKey), changed);
});

test('two live Iceberg checkpoint copies cannot acknowledge each other’s first batch', async (t) => {
  const { open, options, rows } = await fixture(t, 'iceberg');
  await (await open()).close();
  const copy = { ...options, checkpoint: options.checkpoint + '.copy' };
  await cp(options.checkpoint, copy.checkpoint);
  const a = await open();
  const b = await Zerobus.open(copy);
  try {
    await a.ingest('orders', [row], key);
    await assert.rejects(
      b.ingest('orders', [{ id: 7n, name: 'other' }], { idempotencyKey: 'other' }),
      changed,
    );
    assert.equal(await b.getReceipt('orders', 'other'), undefined);
    assert.equal(b.stats().pendingRequests, 1);
  } finally {
    await assert.rejects(b.close(), changed);
  }
  const [report] = (await Zerobus.inspect(copy)).targets;
  assert.equal(report.status, 'history-mismatch');
  assert.equal(report.publishedVersion, null);
  assert.equal(report.pending.group.attemptedVersion, null);
  await assert.rejects(Zerobus.open(copy), changed);
  assert.deepEqual(await rows(), [row]);
});

test('a live Iceberg receipt rejects a fork whose stream has advanced further', async (t) => {
  const { path, options, open } = await fixture(t, 'iceberg');
  await (await open()).close();
  const checkpoint = options.checkpoint + '.copy';
  await cp(options.checkpoint, checkpoint);
  await cp(path, path + '.base', { recursive: true });
  const original = await open();
  const receipt = await original.ingest('orders', [row], key);
  const properties = (await LocalTable.open(path)).properties();
  const stream = Object.keys(properties).find((key) => key.startsWith('zerobus.'));
  await rename(path, path + '.original');
  await cp(path + '.base', path, { recursive: true });
  const fork = await open({ checkpoint });
  await fork.ingest('orders', [{ id: 4n, name: 'other' }], key);
  await fork.ingest('orders', [{ id: 5n, name: 'later' }], { idempotencyKey: 'next' });
  await fork.close();
  await assert.rejects(original.getReceipt('orders', key.idempotencyKey), changed);
  await assert.rejects(original.ingest('orders', [row], key), changed);
  await rename(path, path + '.fork');
  await rename(path + '.base', path);
  const external = await (await LocalTable.open(path)).append([{ id: 6n, name: 'other' }]);
  await external.updateProperties({ [stream]: properties[stream] });
  await assert.rejects(original.getReceipt('orders', key.idempotencyKey), changed);
  await original.close();
  assert.equal((await Zerobus.inspect(options)).targets[0].status, 'history-mismatch');
  await assert.rejects(Zerobus.open(options), changed);
  await rename(path, path + '.external');
  await rename(path + '.original', path);
  const restored = await open();
  assert.equal((await restored.getReceipt('orders', key.idempotencyKey)).version, receipt.version);
});

test('Iceberg preserves the original receipt after an intentional rollback of visible rows', async (t) => {
  const { path, open, rows } = await fixture(t, 'iceberg');
  const external = { id: 7n, name: 'external' };
  const previous = await (await LocalTable.open(path)).append([external]);
  const bus = await open();
  const receipt = await bus.ingest('orders', [row], key);
  await bus.close();
  await (await LocalTable.open(path)).rollback(previous.currentSnapshot()['snapshot-id']);
  const resumed = await open();
  assert.deepEqual(await resumed.ingest('orders', [row], key), { ...receipt, duplicate: true });
  assert.deepEqual(await rows(), [external]);
});
