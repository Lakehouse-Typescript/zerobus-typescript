# Zerobus TypeScript

Send records to Apache Iceberg or Delta Lake over HTTP or bidirectional gRPC. Zerobus keeps pending writes in SQLite and combines small requests into table commits. Each committed request gets a receipt.

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/zerobus-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/zerobus-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Run the [orders example](examples/orders.mjs) from the repository root to retry an HTTP write over gRPC.

~~~sh
npm ci
npm run demo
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

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `zerobus`.

With the server listening on port `8080`, run `node dist/cli.js stats --url http://127.0.0.1:8080` before and after a retry. Compare the reported counts with the receipt from the first write.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `zerobus`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `zerobus` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/zerobus" --version
```

## Guides

[Run a server](GUIDE.md#serve-tables) · [Use HTTP and gRPC](GUIDE.md#send-records) · [Write through an Iceberg REST catalog](GUIDE.md#connect-a-catalog) · [Inspect a checkpoint](GUIDE.md#inspect-a-stopped-checkpoint) · [Recover pending writes](GUIDE.md#recover-pending-writes) · [Development](GUIDE.md#development)

This independent implementation uses the [Zerobus v1 protocol](proto/zerobus.proto) defined in this repository. Its direct ingestion model takes inspiration from [Databricks Zerobus Ingest](https://docs.databricks.com/aws/en/ingestion/zerobus-concepts).
