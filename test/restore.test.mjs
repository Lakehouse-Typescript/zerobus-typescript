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
