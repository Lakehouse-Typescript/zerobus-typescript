# Ingestion guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Serve tables](#serve-tables) · [Send records](#send-records) · [Connect a catalog](#connect-a-catalog) · [Inspect a stopped checkpoint](#inspect-a-stopped-checkpoint) · [Recover pending writes](#recover-pending-writes) · [Manage load](#manage-load) · [Development](#development)

[Working example](examples/orders.mjs)

## Serve tables

Create the destination tables with their intended schemas. In this example, each table has a long column named id and a string column named region. Save the following as config.json. Paths resolve relative to that file.

~~~json
{
  "checkpoint": "data/ingest.sqlite",
  "targets": {
    "orders": { "format": "delta", "path": "data/orders" },
    "archive": { "format": "iceberg", "path": "data/archive" }
  },
  "lingerMs": 10,
  "maxBatchRows": 10000
}
~~~

Set a shared bearer token in the server and producer environments. From a built checkout, start the service with the following commands.

~~~sh
export ZEROBUS_TOKEN="$(openssl rand -hex 32)"
node dist/cli.js serve --config config.json --port 8080 --grpc-port 8081
~~~

The service prints its bound addresses. The installed commands are **zerobus**, **zerobus-ts** and **zerobus-typescript**. Each includes help and version information. SIGTERM and SIGINT close the listeners and flush the queue. Use a dedicated checkpoint per running service.

The default host is 127.0.0.1. Set both --tls-cert and --tls-key to serve HTTPS and encrypted gRPC on a remote interface. Supply a PEM certificate chain and private key. A token grants ingestion access to every configured target and access to receipts and counters. Keep the configuration and checkpoint directory private. Use separate service configurations for independent access policies.

## Send records

The HTTP client and gRPC client share the same calling convention and receipts.

~~~ts
import { ZerobusClient, ZerobusGrpcClient } from 'zerobus-typescript';

const token = process.env.ZEROBUS_TOKEN!;
const client = new ZerobusClient({ url: 'http://127.0.0.1:8080', token });
const rpc = new ZerobusGrpcClient({ address: '127.0.0.1:8081', token });
const rows = [{ id: 9007199254740993n, region: 'west' }];
const request = { idempotencyKey: 'orders-1' };

try {
  console.log(await client.ingest('orders', rows, request));
  console.log(await rpc.ingest('orders', rows, request));
  const stream = rpc.stream([{ target: 'archive', rows, ...request }]);
  for await (const receipt of stream) console.log(receipt);
} finally {
  rpc.close();
}
~~~

Set the gRPC client's tls option to true for platform trust or supply a root certificate as a Buffer. The [service definition](proto/zerobus.proto) ships under the package export zerobus-typescript/proto. Use the zerobus.v1.Ingest service with Append or Stream. Supply authorization metadata in bearer form, and put the UTF-8 JSON rows array in rows_json. Stream acknowledges requests in order and naturally waits for the receiver to read each response. Resume an interrupted stream with the outstanding keys.

The CLI takes an array on stdin or from --file. Use --ndjson for one record per line.

~~~sh
echo '[{"id":"9007199254740993","region":"west"}]' | \
  node dist/cli.js ingest --url http://127.0.0.1:8080 --target orders --key orders-2

echo '{"id":2,"region":"east"}' | \
  node dist/cli.js ingest --grpc 127.0.0.1:8081 --target archive --key orders-3 --ndjson

node dist/cli.js stats --url http://127.0.0.1:8080
~~~

For a direct HTTP request, send the bearer token and an Idempotency-Key. A key consists of 1–256 visible ASCII characters. Scope keys to a target and keep each request's row order stable. Field order within records can change across retries. Escaped field names keep their exact spelling after decoding, including quotes, backslashes and Unicode characters.

~~~sh
curl --fail http://127.0.0.1:8080/v1/ingest/orders \
  -H "Authorization: Bearer $ZEROBUS_TOKEN" \
  -H "Idempotency-Key: orders-4" \
  -H "Content-Type: application/json" \
  -d '{"rows":[{"id":4,"region":"north"}]}'
~~~

| Request | Result |
| --- | --- |
| POST /v1/ingest/{target} | A committed receipt with target, idempotencyKey, rowCount, version and duplicate |
| GET /v1/ingest/{target} with Idempotency-Key | The stored receipt, or HTTP 404 for an outstanding or unknown key |
| GET /v1/stats | Pending requests, rows, bytes and process counters |

POST also accepts application/x-ndjson. Every response uses JSON. A decimal version string identifies the Delta commit or Iceberg snapshot. Coalesced requests share one version. The duplicate field marks a previously submitted key. A different payload under that key returns HTTP 409.

### Value encoding

Use the destination schema to select field names and values. The writers validate types, required fields and table constraints. Signed decimal strings work for `long` fields at every level, including structs, list elements, map keys and map values. A string column keeps its original text. Use the exported `encodeRows` and `decodeRows` functions for nested values. The reserved `$zerobus` field represents typed transport values.

| JavaScript | JSON representation |
| --- | --- |
| 9007199254740993n | {"$zerobus":["bigint","9007199254740993"]} |
| Date at midnight UTC | {"$zerobus":["date","2026-01-01T00:00:00.000Z"]} |
| Uint8Array containing 0 and 255 | {"$zerobus":["binary","AP8="]} |
| Map with one entry | {"$zerobus":["map",[["region","west"]]]} |

Use finite numbers, safe integers, plain records, arrays and the tagged types above. Keep record nesting within 64 levels. Each request defines one validation unit. A schema validation error splits a combined batch into halves at request boundaries. The writer saves both halves in SQLite before continuing in order. Valid neighbors can still share a commit. A request with an invalid row receives HTTP 400 and can be corrected under the same key.

### Copy nested rows between table formats

The Iceberg and Delta readers return JavaScript `Map` values. Send a batch from either reader directly to a matching target. For example, copy one identified batch from a Delta snapshot to an Iceberg table.

~~~ts
const rows = await deltaTable.read()
if (rows.length) {
  await client.ingest('iceberg_orders', rows, {
    idempotencyKey: `orders-snapshot-${deltaTable.version}`,
  })
}
~~~

Use a stable source version, batch boundary and row order for retries. Keep map entries in the same order and use the same representation for each value. A plain JSON producer can send a string-keyed map as an object or any map as an array of `[key, value]` pairs. For a map from `long` to `long`, `[["9007199254740993","42"]]` preserves the full key. Give each key a distinct value after conversion. For example, `"01"` and `"1"` represent the same long key.

Give each field a unique name within its JSON object. Escaped names count by their decoded value, so `"id"` and `"\u0069d"` identify the same field. A duplicate returns `INVALID_ARGUMENT` before queuing. Send the corrected request with the same idempotency key.

Zerobus checks JSON numbers before queuing a request. Equivalent forms such as `1`, `1.0` and `10e-1` share a retry receipt. A number that would round, such as `1.0000000000000001`, returns `INVALID_ARGUMENT` and leaves the queue and existing receipts unchanged. To preserve precision from the start, use strings for exact decimals in compatible columns and `bigint` for large integers.

## Connect a catalog

Pass a configured RestCatalog and table identifier to the library. Choose the catalog's storage provider and credentials in the [Iceberg guide](https://github.com/Lakehouse-Typescript/iceberg-typescript/blob/main/docs/rest-catalogs.md).

~~~ts
import { RestCatalog } from 'iceberg-typescript/rest';
import { Zerobus } from 'zerobus-typescript';

const catalog = await RestCatalog.connect(process.env.ICEBERG_CATALOG_URL!, {
  token: process.env.ICEBERG_BEARER_TOKEN!,
  allowLocalFileIO: true,
});
const bus = await Zerobus.open({
  checkpoint: './data/sales.sqlite',
  targets: {
    sales: { format: 'iceberg', catalog, table: { namespace: ['demo'], name: 'orders' } },
  },
});
try {
  await bus.ingest('sales', [{ id: 1, region: 'west' }], { idempotencyKey: 'web-1' });
} finally {
  await bus.close();
}
~~~

Enable local file access for a trusted catalog with a shared local warehouse. The CLI accepts an Iceberg target with catalogUrl, table and allowLocalFileIO, and reads ICEBERG_BEARER_TOKEN. For remote Delta stores the library accepts a DeltaStorage object in the target's storage field. Configure a storage provider that supports atomic file creation.

## Inspect a stopped checkpoint

Stop the writer and run the following command with its [service configuration](#serve-tables). It prints a JSON report for each configured target and any additional targets with queued requests. Local inspection uses filesystem access. For Iceberg REST tables, supply the usual catalog credentials.

~~~sh
node dist/cli.js inspect --config config.json
~~~

For embedded writers, call `Zerobus.inspect` with the same options you use for `Zerobus.open`.

~~~ts
import { Zerobus } from 'zerobus-typescript';

const report = await Zerobus.inspect({
  checkpoint: './data/ingest.sqlite',
  targets: { orders: { format: 'delta', path: './data/orders' } },
});
for (const target of report.targets) {
  console.log(target.target, target.status, target.action);
}
~~~

Inspection leaves the checkpoint and tables as they are. A clean checkpoint opens in place. After an abrupt stop, keep the SQLite sidecars alongside the database and allow temporary space for a private copy of the database and its recovery journal.

| Status | Next step |
| --- | --- |
| `ready` | Start the writer with this checkpoint. |
| `queued` | Start the writer to publish pending requests. |
| `published` | Start the writer to record receipts for the group already on the table, then drain the rest. |
| `unbound` | Confirm a new target name before starting the writer to register it. |
| `missing-target` | Restore the original target configuration for pending work. |
| `target-changed` | Reconnect the original table or give a replacement table a fresh target name. |
| `table-behind` | Restore the table history that contains the latest confirmed receipt. |
| `checkpoint-behind` | Restore the newer checkpoint that matches the table’s stream sequence. |
| `history-mismatch` | Restore the table and checkpoint together and verify the recorded ingestion history. |
| `unavailable` | Check table access and retained Delta commits, then inspect again. |

The CLI exits with code 0 for the first four statuses, 2 when a target needs attention and 1 for command or checkpoint errors, including an active writer. The API returns `ok: true` for exit code 0 and throws for command or checkpoint errors. The report describes ingestion history at inspection time. The writer checks it again when it starts.

`confirmed` records the first request sequence and receipt version of the last acknowledged group. `pending` counts queued requests, rows and bytes. Its `group` shows the sequence, request count and, once staged, the attempted Delta version or Iceberg snapshot ID. `publishedVersion` identifies an interrupted group’s original commit. All sequences and versions are decimal strings.

`tableVersion` includes other writers’ commits. Compare `confirmed` with the stream’s `marker` to track this writer. Iceberg stores a sequence and snapshot ID. Delta stores a sequence with `version: null`. When Delta expires a marker, inspection reports `marker: null` and checks the transaction log for later writes from this stream. The report contains only progress metadata and recovery instructions.

## Recover pending writes

1. Each request enters SQLite before table publication. A lock database grants one process ownership of the checkpoint. The operating system releases the lock on process exit.
2. The writer selects a prefix for each target and records its exact membership. The Delta writer stores a transaction identifier with the data in the same log version. The Iceberg writer publishes an append and a stream checkpoint property in one metadata transaction. The snapshot summary also records the stream and sequence.
3. A successful commit replaces queued payloads with durable fingerprints and receipts. A restart opens the same checkpoint, checks table identities, resolves pending writes and then accepts new work. Existing versions, markers and the original batch grouping protect retries across process exits.
4. Preserve the checkpoint, its SQLite sidecars, table identity, stream properties and transaction history through recovery. Use a fresh target name or checkpoint for a replacement table. Keep local table storage and the checkpoint synchronized in backups. Each destination commits independently.

Use **await bus.getReceipt(target, key)** to look up a committed request. A lookup or replay checks the table UUID and the latest acknowledged ingestion progress. Each receipt identifies the original commit, including after later updates or deletes.

Restore the table and checkpoint together. Zerobus compares the Iceberg stream sequence and snapshot ID or the Delta transaction sequence and table version with the checkpoint. A temporary metadata outage returns UNAVAILABLE. A table replacement or a detected history mismatch returns TARGET_CHANGED (HTTP 409). Restore the matching history and reopen the writer to resume queued requests.

For Iceberg, keep the stream property and retain snapshots through acknowledgement. Zerobus records the staged snapshot ID in SQLite before publication and compares it with the stream property on recovery. An exact match still identifies the original write after snapshot expiration or a deliberate rollback of the current snapshot. Receipts describe publication, even when later table operations change which rows are visible. If the property and retained snapshots leave an attempt ambiguous, restore the matching history before resuming.

Iceberg v2 and later record a sequence number for each staged snapshot. A retry can proceed when a different snapshot took that position. Once the evidence expires, or for v1 tables with an unresolved attempt, verify the original publication and restore the matching checkpoint.

Before upgrading, drain pending Iceberg writes with the original writer and table. Older checkpoints with completed or ungrouped queued requests upgrade automatically. For an interrupted group that predates snapshot tracking, reconcile the original snapshot and restore a checkpoint with its receipt.

For Delta, retain the original JSON commits for the latest confirmed receipt and any interrupted attempt, including while the transaction marker is live. Zerobus saves a fingerprint of the exact commit bytes in SQLite before publishing them. Startup, inspection and receipt lookup verify the latest confirmed commit against the table. Recovery also verifies the attempted commit before acknowledging an interrupted group. This distinguishes two copies of a table that reused the same stream, sequence and version. Older checkpoints use the recorded version, stream and sequence until the next publication adds a fingerprint.

When a transaction marker expires, keep the JSON log from the latest confirmed receipt through the current table version. Before the first receipt, keep every commit after the target was registered. Older checkpoints that predate registration tracking use version 1 as the first possible append.

Inspection, startup, live appends and receipt lookups verify that range when the marker expires. Only commits from this stream affect recovery. For example, if a backup records version 8 and the stream also acknowledged version 12, inspection reports `checkpoint-behind` even after the transaction marker expires. Restore the checkpoint containing the version 12 receipt before resuming. A running writer also verifies newer stream positions against its local publication records. This protects retries when two writers start from copies of one checkpoint and advance at different rates.

After a lost acknowledgment, resubmit the original key and payload. The clients retry transient unary calls twice by default with a 30-second deadline per attempt. Set retries and timeoutMs to tune this behavior. A temporary storage outage returns UNAVAILABLE after writer retries. The durable queue remains available to the next retry, flush or restart. If recovery needs an expired Delta commit, restore the log history before reopening the writer. Keep receipt history for the required deduplication period. The checkpoint grows with the number of distinct accepted keys.

## Manage load

| Option | Default | Purpose |
| --- | ---: | --- |
| lingerMs | 5 | Time for requests on an idle target to share a commit |
| maxBatchRows | 10,000 | Row limit per request and table commit |
| maxBatchBytes | 4 MiB | Canonical JSON budget per request and combined commit |
| maxPendingRequests | 1,000 | Queued requests across targets |
| maxPendingBytes | 64 MiB | Queued payload bytes across targets |
| retries | 3 | Additional attempts for transient publication errors |

Set maxInFlight on bus.listen() to bound concurrent requests across HTTP and gRPC. The default is 32 per listener. HTTP accepts up to maxBatchBytes plus 1 KiB for the envelope. An oversized request returns HTTP 413. Queue saturation returns HTTP 429. Retry transient errors with the original key and exponential backoff. Use bus.stats() for current queue depth and process counts. Call bus.flush() to drain writes immediately, server.close() to stop a listener, and bus.close() to close all listeners and drain the writer. Each process maintains independent counters.

## Development

~~~sh
npm ci
npm test
npm run format:check
npm run example
npm pack
~~~

The local suite uses temporary Delta and Iceberg tables, a REST catalog, HTTP and gRPC listeners, CLI subprocesses and forced exits around publication. The public type checks cover embedded writers, catalog targets and both clients.
