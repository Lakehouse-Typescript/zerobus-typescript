# Zerobus TypeScript — Direct ingestion for Iceberg and Delta Lake

Append records over HTTP or bidirectional gRPC. Keep pending writes in SQLite, group small requests into table commits and retrieve the same receipt after a retry.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/zerobus-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/zerobus-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Run the [orders example](examples/orders.mjs) in the repository root.

~~~sh
npm ci
npm run example
~~~

The example writes two orders to Delta over HTTP, repeats the same request over gRPC and streams the two orders into an Iceberg archive. It checks the values in both tables, including a 64-bit order ID.

~~~text
Delta rows: 2
Iceberg rows: 2
Duplicate requests: 1
~~~

## Embed a writer

Create a Delta table with an integer ID and a string region, or use an existing table with those columns. Keep the checkpoint on durable storage.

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

## Guides

[Run a server](GUIDE.md#serve-tables) · [Use HTTP and gRPC](GUIDE.md#send-records) · [Write through an Iceberg REST catalog](GUIDE.md#connect-a-catalog) · [Inspect a checkpoint](GUIDE.md#inspect-a-stopped-checkpoint) · [Recover pending writes](GUIDE.md#recover-pending-writes) · [Development](GUIDE.md#development)

This independent implementation uses the [Zerobus v1 protocol](proto/zerobus.proto) defined in this repository. Its direct ingestion model takes inspiration from [Databricks Zerobus Ingest](https://docs.databricks.com/aws/en/ingestion/zerobus-concepts).
