import assert from 'node:assert/strict';
import { cp } from 'node:fs/promises';
import test from 'node:test';
import { FileStorage, openTable } from 'delta-typescript';
import { Zerobus } from 'zerobus-typescript';
import { fixture, key, row } from './helpers.mjs';

const changed = { code: 'TARGET_CHANGED' };
for (const expired of [false, true]) {
  test(
    'live Delta detects a copied writer before returning a receipt or skipping a request ID' +
      (expired ? ' after transaction expiry' : ''),
    async (t) => {
      const { options, open, path, rows } = await fixture(t);
      const initial = await open();
      await initial.ingest('orders', [row], key);
      await initial.close();

      const checkpoint = options.checkpoint + '.copy';
      await cp(options.checkpoint, checkpoint);
      const stale = await Zerobus.open(options);
      try {
        // A rejected request allocates a queue ID even though it never commits.
        await assert.rejects(stale.ingest('orders', [{ id: 1n, extra: true }], { idempotencyKey: 'bad' }), {
          code: 'INVALID_ARGUMENT',
        });
        const other = await open({ checkpoint });
        const payment = { id: 2n, name: 'paid' };
        const retry = { idempotencyKey: 'payment' };
        await other.ingest('orders', [payment], retry);
        await other.close();
        if (expired) {
          const table = await (
            await openTable(path)
          ).setProperties({
            'delta.setTransactionRetentionDuration': 'interval 0 seconds',
          });
          await table.append([{ id: 3n, name: 'external' }]);
        }
        const checks = await Promise.allSettled([
          stale.getReceipt('orders', key.idempotencyKey),
          stale.ingest('orders', [row], key),
          stale.ingest('orders', [payment], retry),
        ]);
        assert.deepEqual(
          checks.map((r) => (r.status === 'rejected' ? r.reason.code : 'ok')),
          ['TARGET_CHANGED', 'TARGET_CHANGED', 'TARGET_CHANGED'],
        );
        assert.equal(stale.stats().pendingRequests, 1);
        assert.deepEqual(
          (await rows()).filter((q) => q.name === 'paid'),
          [payment],
        );
      } finally {
        await stale.close().catch((error) => assert.equal(error.code, changed.code));
      }
      await assert.rejects(Zerobus.open(options), changed);
    },
  );
}

for (const expired of [false, true]) {
  test(
    'Delta receipt lookup overlaps two acknowledged commits' + (expired ? ' and marker expiry' : ''),
    async (t) => {
      const { open, path } = await fixture(t);
      const blocked = Promise.withResolvers();
      const release = Promise.withResolvers();
      let pause = false;
      class Storage extends FileStorage {
        async list(...args) {
          if (pause) {
            pause = false;
            blocked.resolve();
            await release.promise;
          }
          return super.list(...args);
        }
      }
      const storage = new Storage(path);
      const bus = await open({ targets: { orders: { format: 'delta', storage } } });
      const original = await bus.ingest('orders', [row], key);
      pause = true;
      const lookup = bus.getReceipt('orders', key.idempotencyKey);
      try {
        await blocked.promise;
        for (const id of [2n, 3n])
          await bus.ingest('orders', [{ ...row, id }], { idempotencyKey: String(id) });
        if (expired) {
          const table = await (
            await openTable(path)
          ).setProperties({
            'delta.setTransactionRetentionDuration': 'interval 0 seconds',
          });
          await table.append([{ id: 4n, name: 'external' }]);
        }
      } finally {
        release.resolve();
      }
      assert.deepEqual(await lookup, { ...original, duplicate: true });
    },
  );
}
