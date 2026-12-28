import { resolve } from 'node:path';
import { FileStorage, getDeltaErrorCode, openTable, type DeltaStorage } from 'delta-typescript';
import { getIcebergErrorCode } from 'iceberg-typescript';
import type { RestCatalog, TableIdentifier } from 'iceberg-typescript/rest';
import { LocalTable } from 'iceberg-typescript/table';
import type { Checkpoint, Group } from './checkpoint.js';
import type { Row } from './codec.js';
import { invalid, ZerobusError } from './errors.js';

export type Target =
  | { readonly format: 'iceberg'; readonly path: string }
  | {
      readonly format: 'iceberg';
      readonly catalog: Pick<RestCatalog, 'openTable' | 'transaction'>;
      readonly table: TableIdentifier;
    }
  | { readonly format: 'delta'; readonly path: string }
  | { readonly format: 'delta'; readonly storage: DeltaStorage };

export interface Sink {
  verifyIdentity(): Promise<void>;
  append(group: Group): Promise<string>;
}
function changed(): never {
  throw new ZerobusError(
    'TARGET_CHANGED',
    'Table identity or ingestion history changed. Check the target and its checkpoint.',
  );
}
function checkRows(rows: Row[], fields: readonly { name: string; type: unknown }[]) {
  const columns = new Map(fields.map((f) => [f.name, f.type]));
  for (const [i, row] of rows.entries()) {
    for (const [key, value] of Object.entries(row)) {
      if (!columns.has(key)) invalid('Row ' + (i + 1) + ' contains an unknown field.');
      // Plain JSON clients can send exact signed 64-bit values in decimal form.
      if (columns.get(key) === 'long' && typeof value === 'string' && /^-?\d{1,19}$/.test(value))
        row[key] = BigInt(value);
    }
  }
}
// Only a schema error raised by the row writer is a definitive rejection.
// Catalog failures and ambiguous publication outcomes keep the group queued.
async function writeRows<T>(write: () => Promise<T>): Promise<T> {
  try {
    return await write();
  } catch (error) {
    const code = getDeltaErrorCode(error) ?? getIcebergErrorCode(error);
    if (code === 'INVALID_ARGUMENT' || code === 'SCHEMA_MISMATCH')
      throw new ZerobusError('INVALID_ARGUMENT', 'Row validation failed against the target schema.', {
        cause: error,
      });
    throw error;
  }
}
async function deltaSink(name: string, storage: DeltaStorage, db: Checkpoint): Promise<Sink> {
  const uuid = (await openTable(storage)).metadata.id;
  const appId = db.bind(name, 'delta:' + uuid);
  async function open() {
    const table = await openTable(storage);
    if (table.metadata.id !== uuid) changed();
    return table;
  }
  return {
    async verifyIdentity() {
      await open();
    },
    async append(group) {
      const table = await open();
      const previous = table.transactionVersion(appId);
      const sequence = BigInt(group.id);
      if (previous !== undefined && previous > sequence) changed();
      if (group.attempt !== null) {
        const expected = BigInt(group.attempt);
        if (table.version < expected - 1n) changed();
        if (previous === sequence) return group.attempt;
        if (table.version >= expected) {
          // A short retention policy may have expired the transaction marker.
          // Read the exact attempted commit before allowing a second append.
          // Missing history leaves the request queued for operator recovery.
          const path = '_delta_log/' + String(expected).padStart(20, '0') + '.json';
          const raw = await storage.read(path);
          for (const line of new TextDecoder('utf8', { fatal: true }).decode(raw).split('\n')) {
            if (!line.trim()) continue;
            const { txn } = JSON.parse(line);
            if (txn?.appId === appId && String(txn.version) === String(sequence)) return group.attempt;
          }
        }
      } else if (previous === sequence) changed();
      checkRows(group.rows, table.schema.fields);
      // Retain the attempted version before I/O so recovery can identify a
      // completed append even after unrelated writers advance the table.
      db.attempt(group, String(table.version + 1n));
      const written = await writeRows(() =>
        table.append(group.rows, {
          transaction: { appId, version: sequence },
          retries: 0,
        }),
      );
      return String(written.version);
    },
  };
}

interface IceState {
  uuid(): string | undefined;
  properties(): Readonly<Record<string, string>>;
  readonly schema: { readonly fields: readonly { name: string; type: unknown }[] };
}
async function icebergSink(
  name: string,
  target: Extract<Target, { format: 'iceberg' }>,
  db: Checkpoint,
): Promise<Sink> {
  const local = 'path' in target ? resolve(target.path) : undefined;
  const remote =
    'catalog' in target ? { catalog: target.catalog, table: structuredClone(target.table) } : undefined;
  const open = () => (remote ? remote.catalog.openTable(remote.table) : LocalTable.open(local!));
  const uuid = (await open()).uuid();
  if (!uuid) invalid('Iceberg ingestion requires a table UUID.');
  const stream = db.bind(name, 'iceberg:' + uuid);
  function check(table: IceState, group: Group): string | undefined {
    if (table.uuid() !== uuid) changed();
    const marker = table.properties()[stream];
    if (marker !== undefined) {
      if (!/^\d+:\d+$/.test(marker)) changed();
      const [sequence, snapshot] = marker.split(':');
      if (BigInt(sequence!) > BigInt(group.id)) changed();
      if (Number(sequence) === group.id) return snapshot!;
    }
    checkRows(group.rows, table.schema.fields);
  }
  return {
    async verifyIdentity() {
      if ((await open()).uuid() !== uuid) changed();
    },
    async append(group) {
      const snapshotSummary = { 'zerobus.stream': stream, 'zerobus.sequence': String(group.id) };
      let version: string | undefined;
      if (remote) {
        await remote.catalog.transaction(
          remote.table,
          async (tx) => {
            version = check(tx.table, group);
            if (version) return;
            await writeRows(() =>
              tx.append(group.rows, {
                snapshotSummary,
                expectedSnapshotId: tx.table.currentSnapshot()?.['snapshot-id'] ?? null,
              }),
            );
            version = String(tx.table.currentSnapshot()!['snapshot-id']);
            tx.updateProperties({ [stream]: group.id + ':' + version });
          },
          { retries: 0 },
        );
      } else {
        const table = await LocalTable.open(local!);
        version = check(table, group);
        if (version) return version;
        await table.transaction(async (tx) => {
          await writeRows(() =>
            tx.table.append(group.rows, {
              snapshotSummary,
              expectedSnapshotId: table.currentSnapshot()?.['snapshot-id'] ?? null,
            }),
          );
          version = String(tx.table.currentSnapshot()!['snapshot-id']);
          await tx.table.updateProperties({ [stream]: group.id + ':' + version });
        });
      }
      if (!version) changed();
      return version;
    },
  };
}

export async function connect(name: string, target: Target, db: Checkpoint): Promise<Sink> {
  if (!target || typeof target !== 'object') invalid('Expected a table configuration for ' + name);
  if ('path' in target && (typeof target.path !== 'string' || !target.path.trim()))
    invalid('Supply a table path for ' + name);
  if (target.format === 'delta' && ('storage' in target || 'path' in target)) {
    return deltaSink(name, 'storage' in target ? target.storage : new FileStorage(resolve(target.path)), db);
  }
  if (target.format === 'iceberg' && ('catalog' in target || 'path' in target))
    return icebergSink(name, target, db);
  invalid('Supply an Iceberg or Delta table for ' + name);
}
