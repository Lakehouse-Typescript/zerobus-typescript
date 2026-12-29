# Zerobus TypeScript

Send records to Apache Iceberg or Delta Lake over HTTP or bidirectional gRPC. Zerobus keeps pending writes in SQLite and combines small requests into table commits. Each committed request gets a receipt.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/zerobus-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/zerobus-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Run the [orders example](examples/orders.mjs) from the repository root to retry an HTTP write over gRPC.

~~~sh
npm ci
npm run example
~~~

Two orders go to Delta over HTTP. The gRPC retry uses the same key and payload, so Zerobus returns the original receipt and counts one duplicate request.

~~~text
Delta rows: 2
Iceberg rows: 2
Duplicate requests: 1
~~~

Both orders also go to an Iceberg archive. The script checks that both tables preserve every value, including the 64-bit order ID `9007199254740993`.

## Embed a writer

Use a Delta table at `./data/orders` with an integer `id` and a string `region`. Store the SQLite checkpoint on durable storage so the writer can resume after a restart.

~~~ts
import { Zerobus } from 'zerobus-typescript';

const bus = await Zerobus.open({
  checkpoint: './data/ingest.sqlite',
  targets: { orders: { format: 'delta', path: './data/orders' } },
});

try {
  const receipt = await bus.ingest('orders', [{ id: 1, region: 'west' }], {
    idempotencyKey: 'orders-1',
  });
  console.log(receipt.rowCount, receipt.version);
} finally {
  await bus.close();
}
~~~

The receipt reports the number of rows and the committed table version. Reuse `orders-1` for a retry of this batch and choose a fresh key for the next batch.

## Guides

[Run a server](GUIDE.md#serve-tables) · [Use HTTP and gRPC](GUIDE.md#send-records) · [Write through an Iceberg REST catalog](GUIDE.md#connect-a-catalog) · [Inspect a checkpoint](GUIDE.md#inspect-a-stopped-checkpoint) · [Recover pending writes](GUIDE.md#recover-pending-writes) · [Development](GUIDE.md#development)

This independent implementation uses the [Zerobus v1 protocol](proto/zerobus.proto) defined in this repository. Its direct ingestion model takes inspiration from [Databricks Zerobus Ingest](https://docs.databricks.com/aws/en/ingestion/zerobus-concepts).
