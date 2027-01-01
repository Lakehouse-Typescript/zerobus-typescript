// Run `npm run demo` from the repository root.

import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, openTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Zerobus, ZerobusClient, ZerobusGrpcClient } from 'zerobus-typescript';

const root = await mkdtemp(join(tmpdir(), 'zerobus-orders-'));
try {
  const orders = join(root, 'orders');
  const archive = join(root, 'archive');
  await createTable(orders, s.struct({ id: s.long(), region: s.string(), cents: s.integer() }), {
    changeDataFeed: true,
  });
  await LocalTable.create(
    archive,
    defineSchema([required('id', 'long'), required('region', 'string'), required('cents', 'int')]),
    { formatVersion: 2 },
  );
  const bus = await Zerobus.open({
    checkpoint: join(root, 'queue.sqlite'),
    targets: { orders: { format: 'delta', path: orders }, archive: { format: 'iceberg', path: archive } },
  });
  try {
    const token = randomUUID();
    const { url, grpcAddress } = await bus.listen({ token, port: 0, grpcPort: 0 });
    const http = new ZerobusClient({ url, token });
    const grpc = new ZerobusGrpcClient({ address: grpcAddress, token });
    try {
      const rows = [
        { id: 9007199254740993n, region: 'west', cents: 1500 },
        { id: 2n, region: 'east', cents: 900 },
      ];
      const key = { idempotencyKey: 'orders-1' };
      const first = await http.ingest('orders', rows, key);
      const replay = await grpc.ingest('orders', rows, key);
      assert.deepEqual(replay, { ...first, duplicate: true });
      for await (const receipt of grpc.stream([{ target: 'archive', rows, ...key }]))
        assert.equal(receipt.rowCount, 2);
      const delta = await (await openTable(orders)).read();
      const iceberg = await Array.fromAsync((await LocalTable.open(archive)).scan());
      assert.deepEqual(delta, rows);
      assert.deepEqual(iceberg, rows);
      console.log('Delta rows:', delta.length);
      console.log('Iceberg rows:', iceberg.length);
      console.log('Duplicate requests:', bus.stats().duplicates);
    } finally {
      grpc.close();
    }
  } finally {
    await bus.close();
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
