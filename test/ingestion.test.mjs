import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { rename } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import test from 'node:test';
import { createTable, openTable, FileStorage } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { RestCatalog } from 'iceberg-typescript/rest';
import { createIcebergRestHandler } from 'iceberg-typescript/server';
import { Zerobus, encodeRows, decodeRows, ZerobusError, ZerobusGrpcClient } from 'zerobus-typescript';
import { fixture, temporary, schema, deltaSchema, row, key } from './helpers.mjs';

for (const format of ['delta', 'iceberg']) {
  test(
    format + ' batches requests, deduplicates reordered fields, handles invalid neighbors and reopens',
    async (t) => {
      const { open, rows, options } = await fixture(t, format);
      const bus = await open();
      await assert.rejects(Zerobus.open(options), { code: 'CHECKPOINT_BUSY' });
      const a = bus.ingest('orders', [row], key);
      const b = bus.ingest('orders', [{ name: row.name, id: row.id }], key);
      const c = bus.ingest('orders', [{ id: '2', name: 'B' }], { idempotencyKey: 'another' });
      const [first, replay, next] = await Promise.all([a, b, c]);
      assert.equal(first.duplicate, false);
      assert.equal(first.version, next.version);
      assert.deepEqual(replay, { ...first, duplicate: true });
      assert.deepEqual(await rows(), [row, { id: 2n, name: 'B' }]);
      assert.equal(bus.stats().commits, 1);
      assert.equal(bus.stats().pendingRequests, 0);
      await assert.rejects(bus.ingest('orders', [{ ...row, id: 1n }], key), { code: 'KEY_CONFLICT' });
      const requests = await Promise.allSettled([
        bus.ingest('orders', [{ id: 3, name: 'C' }], { idempotencyKey: 'c' }),
        bus.ingest('orders', [{ id: 4 }], { idempotencyKey: 'missing' }),
        bus.ingest('orders', [{ id: 5, name: 'D' }], { idempotencyKey: 'd' }),
      ]);
      assert.deepEqual(
        requests.map((r) => r.status),
        ['fulfilled', 'rejected', 'fulfilled'],
      );
      assert.equal(requests[1].reason.code, 'INVALID_ARGUMENT');
      assert.deepEqual((await rows()).map((r) => r.id).sort(), [2n, 3n, 5n, row.id]);
      await assert.rejects(
        bus.ingest('orders', [row, { id: 10, name: 'e', extra: true }], { idempotencyKey: 'extra' }),
        { code: 'INVALID_ARGUMENT' },
      );
      await assert.rejects(bus.ingest('orders', [{ name: 4, id: 4 }], { idempotencyKey: 'type' }), {
        code: 'INVALID_ARGUMENT',
      });
      assert.equal((await rows()).length, 4);
      assert.equal(bus.stats().rejected, 3);
      await bus.close();
      await assert.rejects(bus.ingest('orders', [row], key), { code: 'CLOSED' });
      const reopened = await open();
      assert.deepEqual(await reopened.ingest('orders', [row], key), replay);
      assert.deepEqual(await reopened.getReceipt('orders', key.idempotencyKey), replay);
      assert.equal(reopened.stats().commits, 0);
    },
  );
  for (const phase of ['queued', 'committed']) {
    test(format + ' recovers a process exit while ' + phase + ' with a different batch limit', async (t) => {
      const { open, rows, options, path } = await fixture(t, format);
      const result = spawnSync(
        process.execPath,
        [fileURLToPath(new URL('./crash.mjs', import.meta.url)), phase, JSON.stringify(options)],
        { encoding: 'utf8', timeout: 180000 },
      );
      assert.equal(result.status, 42, result.stderr);
      const before = await rows();
      assert.equal(before.length, phase === 'queued' ? 0 : 2);
      let original;
      if (phase === 'committed') {
        const table = format === 'delta' ? await openTable(path) : await LocalTable.open(path);
        original = String(format === 'delta' ? table.version : table.currentSnapshot()['snapshot-id']);
        await table.append([{ id: 9n, name: 'external' }]);
      }
      const bus = await open({ maxBatchRows: 1 });
      const receipt = await bus.ingest('orders', [row], key);
      assert.equal(receipt.duplicate, true);
      const second = await bus.getReceipt('orders', 'batch-2');
      if (original) {
        assert.equal(receipt.version, original);
        assert.equal(second.version, original);
      } else assert.notEqual(receipt.version, second.version);
      assert.deepEqual(
        (await rows()).map((r) => r.id).sort(),
        phase === 'queued' ? [2n, row.id] : [2n, 9n, row.id],
      );
      assert.equal(bus.stats().pendingRequests, 0);
    });
  }
  test(format + ' pins checkpoint identity across a table replacement', async (t) => {
    const { open, path, options } = await fixture(t, format);
    const bus = await open();
    await bus.ingest('orders', [row], key);
    const { url, grpcAddress } = await bus.listen({ token: 'live-replacement', port: 0, grpcPort: 0 });
    const grpc = new ZerobusGrpcClient({ address: grpcAddress, token: 'live-replacement', retries: 0 });
    t.after(() => grpc.close());
    await rename(path, path + '.old');
    if (format === 'delta') await createTable(path, deltaSchema);
    else await LocalTable.create(path, schema);
    const headers = {
      authorization: 'Bearer live-replacement',
      'idempotency-key': key.idempotencyKey,
      'content-type': 'application/json',
    };
    for (const method of ['POST', 'GET']) {
      const result = await fetch(url + '/v1/ingest/orders', {
        method,
        headers,
        ...(method === 'POST' && { body: '{"rows":' + encodeRows([row]) + '}' }),
      });
      assert.equal(result.status, 409);
      assert.equal((await result.json()).code, 'TARGET_CHANGED');
    }
    await assert.rejects(grpc.ingest('orders', [row], key), { code: 'TARGET_CHANGED' });
    await assert.rejects(bus.ingest('orders', [row], key), { code: 'TARGET_CHANGED' });
    await assert.rejects(bus.getReceipt('orders', key.idempotencyKey), { code: 'TARGET_CHANGED' });
    assert.equal(bus.stats().pendingRequests, 0);
    await bus.close();
    await assert.rejects(Zerobus.open(options), { code: 'TARGET_CHANGED' });
  });
}

test('queue limits, key isolation, caller mutation, explicit flush and shutdown', async (t) => {
  const { open, rows } = await fixture(t, 'delta', {
    lingerMs: 60000,
    maxPendingRequests: 1,
    maxBatchRows: 1,
    maxBatchBytes: 200,
  });
  const bus = await open();
  const input = { ...row };
  const first = bus.ingest('orders', [input], key);
  input.name = 'after';
  const duplicate = bus.ingest('orders', [row], key);
  await assert.rejects(bus.ingest('orders', [row], { idempotencyKey: 'other' }), { code: 'OVERLOADED' });
  await assert.rejects(bus.ingest('orders', [row, row], key), { code: 'TOO_LARGE' });
  await assert.rejects(bus.ingest('orders', [{ ...row, name: 'a'.repeat(200) }], key), { code: 'TOO_LARGE' });
  await assert.rejects(bus.ingest('orders', [row], { idempotencyKey: 'bad key' }), {
    code: 'INVALID_ARGUMENT',
  });
  await assert.rejects(bus.ingest('unknown', [row], key), { code: 'UNKNOWN_TARGET' });
  assert.equal(bus.stats().pendingRequests, 1);
  await bus.flush();
  assert.equal((await first).duplicate, false);
  assert.equal((await duplicate).duplicate, true);
  assert.deepEqual(await rows(), [row]);
  const last = bus.ingest('orders', [{ id: 77n, name: 'final' }], { idempotencyKey: 'final' });
  await Promise.all([last, bus.close(), bus.close()]);
  assert.equal((await rows()).length, 2);
});

test('a failed storage operation keeps the batch available for replay', async (t) => {
  const { path, options, rows } = await fixture(t);
  let online = true;
  class Storage extends FileStorage {
    async list(...args) {
      if (!online) throw new Error('Storage unavailable');
      return super.list(...args);
    }
    async listFrom(...args) {
      if (!online) throw new Error('Storage unavailable');
      return super.listFrom(...args);
    }
  }
  const storage = new Storage(path);
  const bus = await Zerobus.open({
    ...options,
    retries: 1,
    targets: { orders: { format: 'delta', storage } },
  });
  t.after(() => bus.close());
  online = false;
  await assert.rejects(bus.ingest('orders', [row], key), { code: 'UNAVAILABLE' });
  assert.equal(bus.stats().retries, 1);
  assert.equal(bus.stats().pendingRequests, 1);
  online = true;
  const result = await bus.ingest('orders', [row], key);
  assert.equal(result.duplicate, true);
  online = false;
  await assert.rejects(bus.ingest('orders', [row], key), { code: 'UNAVAILABLE' });
  await assert.rejects(bus.getReceipt('orders', key.idempotencyKey), { code: 'UNAVAILABLE' });
  online = true;
  assert.deepEqual(await bus.getReceipt('orders', key.idempotencyKey), result);
  assert.deepEqual(await rows(), [row]);
});

test('Delta pins each new attempt across a conflict and a lost acknowledgement', async (t) => {
  const { path, open, rows } = await fixture(t);
  const external = { id: 7n, name: 'external' };
  const reads = [];
  class Storage extends FileStorage {
    #attempts = 0;
    async read(key, ...rest) {
      if (key.endsWith('.json')) reads.push(key);
      return super.read(key, ...rest);
    }
    async create(key, body) {
      if (!key.endsWith('.json')) return super.create(key, body);
      if (++this.#attempts === 1) {
        await (await openTable(path)).append([external]);
        return false;
      }
      const result = await super.create(key, body);
      if (this.#attempts === 2) throw new Error('Lost acknowledgement');
      return result;
    }
  }
  const storage = Object.freeze(new Storage(path));
  const bus = await open({ targets: { orders: { format: 'delta', storage } } });
  const receipt = await bus.ingest('orders', [row], key);
  assert.equal(receipt.version, '2');
  assert.equal(bus.stats().retries, 2);
  assert.deepEqual(await rows(), [external, row]);
  reads.length = 0;
  await bus.ingest('orders', [row], { idempotencyKey: 'next' });
  // The normal append reuses the previous log read and fingerprints the new
  // commit before sending it to storage.
  assert.equal(reads.filter((key) => key.endsWith('02.json')).length, 1);
  assert.equal(reads.filter((key) => key.endsWith('03.json')).length, 0);
  await bus.close();
  const resumed = await open();
  assert.deepEqual(await resumed.getReceipt('orders', key.idempotencyKey), { ...receipt, duplicate: true });
});

test('Iceberg REST retries an unpublished snapshot and recovers a lost acknowledgement', async (t) => {
  const root = await temporary(t);
  const store = await SQLiteCatalog.open(':memory:', { warehouse: join(root, 'warehouse') });
  t.after(() => store.close());
  const handler = createIcebergRestHandler(store, { allowUnauthenticated: true });
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    fetch: (url, options) => handler(new Request(url, options)),
  });
  const table = { namespace: ['sales'], name: 'orders' };
  await catalog.createNamespace(table.namespace);
  await catalog.createTable(table, schema, { formatVersion: 2 });
  const external = { id: 9n, name: 'external' };
  let attempts = 0;
  let abandoned;
  let concurrentReceipt;
  const wrapper = {
    openTable: catalog.openTable.bind(catalog),
    async transaction(id, work, options) {
      if (++attempts === 1) {
        return catalog.transaction(
          id,
          async (tx) => {
            await work(tx);
            abandoned = tx.table.currentSnapshot()['snapshot-id'];
            // A different snapshot takes this table sequence before publication.
            await catalog.transaction(id, async (other) => {
              await other.append([external]);
            });
            throw new Error('Interrupted before publication');
          },
          options,
        );
      }
      const result = await catalog.transaction(id, work, options);
      if (attempts === 2) throw new Error('Lost response');
      if (attempts === 4) concurrentReceipt = await bus.getReceipt('orders', key.idempotencyKey);
      return result;
    },
  };
  const bus = await Zerobus.open({
    checkpoint: join(root, 'bus.sqlite'),
    targets: { orders: { format: 'iceberg', catalog: wrapper, table } },
  });
  t.after(() => bus.close());
  const receipt = await bus.ingest('orders', [row], key);
  assert.equal(bus.stats().retries, 2);
  const committed = await catalog.openTable(table);
  assert.ok(abandoned);
  assert.notEqual(String(abandoned), receipt.version);
  assert.equal(String(committed.currentSnapshot()['snapshot-id']), receipt.version);
  assert.equal(committed.metadata.snapshots.length, 2);
  assert.deepEqual(
    (await Array.fromAsync(committed.scan())).sort((a, b) => Number(a.id - b.id)),
    [external, row],
  );
  await bus.ingest('orders', [row], { idempotencyKey: 'next' });
  assert.deepEqual(concurrentReceipt, { ...receipt, duplicate: true });
  await catalog.dropTable(table);
  await catalog.createTable(table, schema, { formatVersion: 2 });
  await assert.rejects(bus.ingest('orders', [row], key), { code: 'TARGET_CHANGED' });
  await assert.rejects(bus.getReceipt('orders', key.idempotencyKey), { code: 'TARGET_CHANGED' });
  assert.deepEqual(await Array.fromAsync((await catalog.openTable(table)).scan()), []);
});

test('typed row codec preserves nested bytes, dates and signed integers and rejects lossy input', () => {
  const rows = [{ ...row, details: [Buffer.from([0, 255]), new Date('2026-01-01'), -0, null] }];
  assert.deepEqual(decodeRows(encodeRows(rows)), rows);
  for (const value of [
    undefined,
    Symbol(),
    NaN,
    Infinity,
    Number.MAX_SAFE_INTEGER + 1,
    { $zerobus: ['tag'] },
    new Set(),
  ]) {
    assert.throws(() => encodeRows([{ value }]), ZerobusError);
  }
  assert.throws(() => decodeRows('[{"id":{"$zerobus":["bigint","nan"]}}]'), ZerobusError);
  assert.throws(() => decodeRows(new Uint8Array([255])), ZerobusError);
});

test('typed maps preserve entry order and sliced bytes through the row codec', () => {
  const bytes = Buffer.from([1, 0, 255, 2]).subarray(1, 3);
  const values = new Map([
    [row.id, new Map([['attachment', bytes]])],
    ['001', null],
    ['__proto__', new Map()],
  ]);
  const encoded = encodeRows([{ values }]);
  const [decoded] = decodeRows(encoded);
  assert.deepEqual(decoded.values, values);
  assert.deepEqual(Array.from(decoded.values.keys()), [row.id, '001', '__proto__']);
  assert.equal(encodeRows([decoded]), encoded);
  for (const pairs of [
    [
      ['a', 1],
      ['a', 2],
    ],
    [['a']],
    ['ab'],
    [[{ $zerobus: ['negativeZero'] }, 1]],
  ]) {
    const json = JSON.stringify([{ values: { $zerobus: ['map', pairs] } }]);
    assert.throws(() => decodeRows(json), { code: 'INVALID_ARGUMENT' });
  }
  const cycle = new Map();
  cycle.set('self', cycle);
  assert.throws(() => encodeRows([{ cycle }]), { code: 'INVALID_ARGUMENT' });
});

test('each JSON object has distinct decoded field names, including typed values', () => {
  for (const json of [
    '[{"id":9007199254740993,"id":22}]',
    '[{"address":[{"city":"Oslo","c\\u0069ty":"Lima"}]}]',
    '[{"id":{"$zerobus":["bigint","1"],"$zerobus":["bigint","2"]}}]',
    '[{"😀":1,"\\ud83d\\ude00":1}]',
    '[{"a\\"b":1,"a\\u0022b":2}]',
    '[{"":0,"":1}]',
    '[{"__proto__":1,"__proto__":2}]',
  ]) {
    assert.throws(() => decodeRows(json), { code: 'INVALID_ARGUMENT', message: /duplicate/i }, json);
  }
  const rows = [
    { '': 1, id: 3, child: { id: '":\\"', ['__proto__']: 'x' }, 'a:b': [{ id: 9n }, { id: 2n }] },
    { id: 1, ID: 2, 'a\\': 'a,b: {"key":true}', child: {} },
  ];
  assert.deepEqual(decodeRows(encodeRows(rows)), rows);
  assert.deepEqual(decodeRows('[{"\\u0069d":1},{"id":2}]'), [{ id: 1 }, { id: 2 }]);
});

test('JSON numbers keep their decimal value and signed zero through row encoding', () => {
  const encoded =
    '[{"values":[-0,-0.0e+5,0,0e-999999,0.100,123.450e-2,5e-324,-2.2250738585072014e-308,' +
    '9007199254740991,-9007199254740991.0,{"$zerobus":["bigint","9223372036854775807"]},"1e-400"]}]';
  const rows = decodeRows(encoded);
  assert.deepEqual(rows[0].values, [
    -0,
    -0,
    0,
    0,
    0.1,
    1.2345,
    Number.MIN_VALUE,
    -2.2250738585072014e-308,
    Number.MAX_SAFE_INTEGER,
    Number.MIN_SAFE_INTEGER,
    9223372036854775807n,
    '1e-400',
  ]);
  assert.deepEqual(decodeRows(encodeRows(rows)), rows);
});

test('row decoding rejects nested numbers that overflow, round or exceed the safe integer range', () => {
  for (const token of [
    '9007199254740992',
    '-9007199254740993',
    '9007199254740991.1',
    '1.0000000000000001',
    '-0.10000000000000001',
    '1234567890123456789e-16',
    '1e-400',
    '-1e-400',
    '4e-324',
    '1e309',
    '-1e309',
    '1.7976931348623157e308',
  ]) {
    assert.throws(
      () => decodeRows('[{"values":[{"amount":' + token + '}]}]'),
      { code: 'INVALID_ARGUMENT' },
      token,
    );
  }
});
