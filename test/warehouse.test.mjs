import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { createTable, openTable, s } from 'delta-typescript';
import { defineSchema, optional, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Zerobus, ZerobusClient, ZerobusGrpcClient } from 'zerobus-typescript';
import { fixture, key, row, temporary } from './helpers.mjs';

async function createTarget(root, format) {
  const path = join(root, format);
  if (format === 'iceberg') {
    await LocalTable.create(
      path,
      defineSchema([
        required('id', 'long'),
        required('items', {
          type: 'list',
          element: {
            type: 'struct',
            fields: [required('id', 'long'), required('sku', 'string'), optional('discount', 'long')],
          },
        }),
        required('totals', { type: 'map', key: 'string', value: 'long' }),
        required('parents', { type: 'map', key: 'long', value: { type: 'list', element: 'long' } }),
      ]),
      { formatVersion: 3 },
    );
  } else {
    await createTable(
      path,
      s.struct({
        id: s.long(),
        items: s.array(s.struct({ id: s.long(), sku: s.string(), discount: s.long().nullable() }).nullable()),
        totals: s.map(s.string(), s.long().nullable()),
        parents: s.map(s.long(), s.array(s.long().nullable())),
      }),
    );
  }
  return { format, path };
}

async function read({ format, path }) {
  const rows =
    format === 'delta'
      ? await (await openTable(path)).read()
      : await Array.fromAsync((await LocalTable.open(path)).scan());
  return rows.sort((a, b) => Number(a.id - b.id));
}

for (const format of ['iceberg', 'delta']) {
  test(format + ' recovers a published half and isolates the failed request after restart', async (t) => {
    const { options, open, rows } = await fixture(t, format);
    const result = spawnSync(
      process.execPath,
      [fileURLToPath(new URL('./crash.mjs', import.meta.url)), 'split', JSON.stringify(options)],
      { encoding: 'utf8', timeout: 180000 },
    );
    assert.equal(result.status, 42, result.stderr);
    assert.equal((await rows()).length, 4);
    const [report] = (await Zerobus.inspect(options)).targets;
    assert.equal(report.status, 'published');
    assert.equal(report.pending.group.requests, 4);
    assert.equal(report.pending.requests, 8);

    // Recovery reuses the first commit. The right half keeps its boundary even
    // with a new limit, so requests 7 and 8 can still share a commit.
    const bus = await open({ maxBatchRows: 1 });
    for (const i of [1, 2, 3, 4]) {
      const receipt = await bus.getReceipt('orders', 'batch-' + i);
      assert.equal(receipt.version, report.publishedVersion);
      assert.equal(receipt.duplicate, true);
    }
    assert.equal((await bus.ingest('orders', [row], key)).version, report.publishedVersion);
    assert.equal(await bus.getReceipt('orders', 'batch-6'), undefined);
    const last = await bus.getReceipt('orders', 'batch-8');
    assert.equal((await bus.getReceipt('orders', 'batch-7')).version, last.version);
    assert.notEqual((await bus.getReceipt('orders', 'batch-5')).version, last.version);
    assert.equal(bus.stats().rejected, 1);
    assert.equal(bus.stats().pendingRequests, 0);
    assert.deepEqual((await rows()).map((r) => r.id).sort(), [2n, 3n, 4n, 5n, 7n, 8n, row.id]);
    const corrected = await bus.ingest('orders', [{ ...row, id: 6n }], { idempotencyKey: 'batch-6' });
    assert.equal(corrected.duplicate, false);
  });

  test(format + ' reads exact long strings through HTTP, gRPC and nested table types', async (t) => {
    const root = await temporary(t);
    const orders = await createTarget(root, format);
    const mirror = await createTarget(root, format === 'iceberg' ? 'delta' : 'iceberg');
    const bus = await Zerobus.open({ checkpoint: join(root, 'log.sqlite'), targets: { orders, mirror } });
    t.after(() => bus.close());
    const token = 'nested-values';
    const { url, grpcAddress } = await bus.listen({ token, port: 0, grpcPort: 0 });
    const http = new ZerobusClient({ token, url });
    const grpc = new ZerobusGrpcClient({ token, address: grpcAddress });
    t.after(() => grpc.close());
    const min = '-9223372036854775808',
      max = '9223372036854775807',
      id = '9007199254740993';
    const order = {
      id,
      items: [{ id: max, sku: id }, { id: min, sku: '2', discount: null }, null],
      totals: { [id]: max, sale: null },
      parents: [
        [min, [id, null]],
        [max, [min]],
      ],
    };
    const receipt = await http.ingest('orders', [order], key);
    assert.deepEqual(await grpc.ingest('orders', [order], key), { ...receipt, duplicate: true });
    assert.equal(order.items[0].id, max);
    const next = { ...order, id: '7' };
    await grpc.ingest('orders', [next], { idempotencyKey: 'next' });
    for (const change of [
      {
        parents: [
          ['1', []],
          ['01', []],
        ],
      },
      {
        parents: [
          ['2', []],
          [2n, []],
        ],
      },
      { parents: [['3']] },
      { items: [{ id: '9223372036854775808', sku: 'too big' }] },
      { items: [{ id: '1.2', sku: 'fraction' }] },
    ]) {
      await assert.rejects(grpc.ingest('orders', [{ ...order, ...change }], { idempotencyKey: 'bad' }), {
        code: 'INVALID_ARGUMENT',
      });
      assert.equal(await bus.getReceipt('orders', 'bad'), undefined);
    }
    const actual = await read(orders);
    const fields = {
      items: [
        { id: BigInt(max), sku: id, discount: null },
        { id: BigInt(min), sku: '2', discount: null },
        null,
      ],
      totals: new Map([
        [id, BigInt(max)],
        ['sale', null],
      ]),
      parents: new Map([
        [BigInt(min), [BigInt(id), null]],
        [BigInt(max), [BigInt(min)]],
      ]),
    };
    assert.deepEqual(actual, [
      { id: 7n, ...fields },
      { id: BigInt(id), ...fields },
    ]);

    // Both table readers return Map values. Send their output directly to the other format.
    const copied = await grpc.ingest('mirror', actual, key);
    assert.deepEqual(await http.ingest('mirror', actual, key), { ...copied, duplicate: true });
    assert.deepEqual(await read(mirror), actual);
  });
}
