# Zerobus TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

[Working example](examples/orders.mjs)

| Task | API | Behavior |
| --- | --- | --- |
| Append a batch | [Zerobus.open and ingest](README.md#embed-a-writer) | Register existing Iceberg and Delta tables. Each request commits as a unit to its named target. |
| Stream records | [ZerobusGrpcClient.stream](GUIDE.md#send-records) | Reuse a bidirectional RPC and receive an ordered receipt per batch. |
| Accept web producers | [ZerobusClient](GUIDE.md#send-records) | Send JSON or NDJSON over authenticated HTTP. Read receipts across protocols. |
| Copy nested rows | [Map and long fields](GUIDE.md#copy-nested-rows-between-table-formats) | Pass Iceberg and Delta reader output directly to either target. Preserve 64-bit values in structs, lists and maps. |
| Use catalog-managed tables | [Iceberg REST targets](GUIDE.md#connect-a-catalog) | Commit table data and ingestion progress in one catalog transaction. |
| Inspect a checkpoint | [Zerobus.inspect and CLI](GUIDE.md#inspect-a-stopped-checkpoint) | Compare receipts and pending groups with table history before restarting. |
| Recover writes | [Checkpoint and replay](GUIDE.md#recover-pending-writes) | Store queued payloads, stable commit groups, fingerprints and receipts in SQLite. Recover after interrupted publication. |
| Manage load | [Batch settings](GUIDE.md#manage-load) | Bound rows, request bytes and pending work. Combine small writes and isolate schema violations. |
| Operate a service | [CLI](GUIDE.md#serve-tables) | Configure named targets, bearer authorization and TLS. Read queue statistics and drain on shutdown. |
