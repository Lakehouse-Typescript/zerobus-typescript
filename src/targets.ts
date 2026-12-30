import { resolve } from 'node:path';
import {
  FileStorage,
  getDeltaErrorCode,
  openTable,
  type DeltaField,
  type DeltaStorage,
} from 'delta-typescript';
import { getIcebergErrorCode } from 'iceberg-typescript';
import type { RestCatalog, TableIdentifier } from 'iceberg-typescript/rest';
import { LocalTable } from 'iceberg-typescript/table';
import type { Checkpoint, Group, Progress } from './checkpoint.js';
import { digest, plain, type Row } from './codec.js';
import { deltaHistory, deltaLogPath, icebergMarker, recoverIceberg } from './history.js';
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
type Column = LocalTable['schema']['fields'][number] | DeltaField;

// A plain JSON producer can use decimal text for signed 64-bit fields. Work
// on the checkpoint's decoded copy, keeping the original retry fingerprint.
function convertLongs(value: unknown, type: Column['type']): unknown {
  if (typeof type === 'string') {
    return type === 'long' && typeof value === 'string' && /^-?\d{1,19}$/.test(value) ? BigInt(value) : value;
  }
  if (value == null) return value;
  if (type.type === 'struct') {
    if (plain(value)) {
      for (const field of type.fields) {
        if (Object.hasOwn(value, field.name)) value[field.name] = convertLongs(value[field.name], field.type);
      }
    }
  } else if (type.type === 'list' || type.type === 'array') {
    if (Array.isArray(value)) {
      const element = type.type === 'list' ? type.element : type.elementType;
      for (let i = 0; i < value.length; i++) value[i] = convertLongs(value[i], element);
    }
  } else if (type.type === 'map') {
    const key = 'key' in type ? type.key : type.keyType;
    const item = 'value' in type ? type.value : type.valueType;
    if (value instanceof Map) value = Array.from(value);
    if (key === 'string' && plain(value)) {
      for (const k of Object.keys(value)) value[k] = convertLongs(value[k], item);
    } else if (Array.isArray(value)) {
      // Distinct decimal spellings can collapse to one key during conversion.
      const seen = key === 'long' ? new Set<bigint>() : undefined;
      for (const pair of value) {
        if (!Array.isArray(pair) || pair.length !== 2) invalid('Expected a map entry with a key and value.');
        pair[0] = convertLongs(pair[0], key);
        pair[1] = convertLongs(pair[1], item);
        if (seen && (typeof pair[0] === 'bigint' || Number.isSafeInteger(pair[0]))) {
          const id = BigInt(pair[0]);
          if (seen.has(id)) invalid('Each long map key must be unique.');
          seen.add(id);
        }
      }
    }
  }
  return value;
}

function checkRows(rows: Row[], fields: readonly Column[]) {
  const columns = new Map(fields.map((f) => [f.name, f.type]));
  for (const [i, row] of rows.entries()) {
    for (const [key, value] of Object.entries(row)) {
      const type = columns.get(key);
      if (type === undefined) invalid('Row ' + (i + 1) + ' contains an unknown field.');
      row[key] = convertLongs(value, type);
    }
  }
}
// Only a schema error raised by the row writer is a definitive rejection.
// Catalog failures and ambiguous publication outcomes keep the group queued.
async function writeRows<T>(write: () => Promise<T>): Promise<T> {
  try {
    return await write();
  } catch (error) {
    // Older table writers report schema mismatches as INVALID_ARGUMENT.
    const code: string | undefined = getDeltaErrorCode(error) ?? getIcebergErrorCode(error);
    if (code === 'INVALID_ARGUMENT' || code === 'SCHEMA_MISMATCH')
      throw new ZerobusError('INVALID_ARGUMENT', 'Row validation failed against the target schema.', {
        cause: error,
      });
    throw error;
  }
}
// Observe a single table operation without mutating a shared storage adapter.
// Bind methods to the original receiver for adapters with private fields.
function trackLog(
  storage: DeltaStorage,
  confirmed: Progress | undefined,
  beforeCreate?: (version: string, hash: string) => void,
) {
  const previous = confirmed && deltaLogPath(confirmed.version);
  let bytes: Uint8Array | undefined;
  const read: DeltaStorage['read'] = async (key, range, signal) => {
    const raw = await storage.read(key, range, signal);
    if (key === previous && !range) bytes = raw;
    return raw;
  };
  const create: DeltaStorage['create'] =
    storage.create &&
    (async (key, data) => {
      const match = /^_delta_log\/(\d{20})\.json$/.exec(key);
      if (match) beforeCreate?.(String(BigInt(match[1]!)), digest(data));
      return storage.create!(key, data);
    });
  const tracked = new Proxy<DeltaStorage>(Object.create(storage), {
    get(_, key) {
      if (key === 'read') return read;
      if (key === 'create') return create;
      const value = Reflect.get(storage, key);
      return typeof value === 'function' ? value.bind(storage) : value;
    },
  });
  return { storage: tracked, previousBytes: () => bytes };
}

async function deltaSink(name: string, storage: DeltaStorage, db: Checkpoint): Promise<Sink> {
  const initial = await openTable(storage);
  const uuid = initial.metadata.id;
  const appId = db.bind(name, 'delta:' + uuid, initial.version);
  const history = deltaHistory(storage, appId);
  const start = db.deltaStart(name);
  await history.recover(initial, db.confirmed(name), db.firstPending(name), start);
  async function open(group?: Group) {
    // A concurrent append can advance the checkpoint while this read is in flight.
    const confirmed = db.confirmed(name);
    // Pin the exact bytes before the log becomes visible, including when
    // publication succeeds but the writer exits before recording receipts.
    const tracked = trackLog(
      storage,
      confirmed,
      group && ((version, hash) => db.attempt(group, version, hash)),
    );
    const table = await openTable(tracked.storage);
    if (table.metadata.id !== uuid) changed();
    // Queue IDs can have gaps. Another writer restored from a copy can publish
    // a lower ID than our next one, including while its marker is expiring.
    const pending = group && {
      sequence: BigInt(group.id),
      attempt: group.attempt,
      deltaHash: group.deltaHash,
    };
    const published = await history.recover(
      table,
      confirmed,
      pending,
      start,
      tracked.previousBytes(),
      group ? undefined : (sequence) => db.publication(name, sequence),
    );
    return { table, published };
  }
  return {
    async verifyIdentity() {
      await open();
    },
    async append(group) {
      const { table, published } = await open(group);
      const sequence = BigInt(group.id);
      if (published !== undefined) {
        group.deltaHash = published.deltaHash;
        return published.version;
      }
      checkRows(group.rows, table.schema.fields);
      const written = await writeRows(() =>
        table.append(group.rows, {
          transaction: { appId, version: sequence },
          retries: 0,
        }),
      );
      if (group.attempt !== String(written.version) || !group.deltaHash) changed();
      return group.attempt;
    },
  };
}

interface IceState {
  readonly metadata: LocalTable['metadata'];
  uuid(): string | undefined;
  properties(): Readonly<Record<string, string>>;
  readonly schema: { readonly fields: readonly Column[] };
}
export function icebergSource(target: Extract<Target, { format: 'iceberg' }>) {
  const local = 'path' in target ? resolve(target.path) : undefined;
  const remote =
    'catalog' in target ? { catalog: target.catalog, table: structuredClone(target.table) } : undefined;
  const open = () => (remote ? remote.catalog.openTable(remote.table) : LocalTable.open(local!));
  return { local, remote, open };
}
async function icebergSink(
  name: string,
  target: Extract<Target, { format: 'iceberg' }>,
  db: Checkpoint,
): Promise<Sink> {
  const { local, remote, open } = icebergSource(target);
  const initial = await open();
  const uuid = initial.uuid();
  if (!uuid) invalid('Iceberg ingestion requires a table UUID.');
  const stream = db.bind(name, 'iceberg:' + uuid);
  function readMarker(table: IceState): Progress | undefined {
    if (table.uuid() !== uuid) changed();
    return icebergMarker(table.properties()[stream]);
  }
  recoverIceberg(initial.metadata, stream, readMarker(initial), db.confirmed(name), db.firstPending(name));
  function check(table: IceState, group: Group): string | undefined {
    const published = recoverIceberg(table.metadata, stream, readMarker(table), db.confirmed(name), {
      sequence: BigInt(group.id),
      attempt: group.attempt,
      icebergSequence: group.icebergSequence,
    });
    if (published) return published;
    checkRows(group.rows, table.schema.fields);
  }
  return {
    async verifyIdentity() {
      const confirmed = db.confirmed(name);
      const table = await open();
      const marker = readMarker(table);
      // This lookup can overlap one or more publications. A newer marker
      // must identify an exact snapshot staged or acknowledged by this writer.
      const concurrent =
        marker && confirmed && marker.sequence > confirmed.sequence
          ? db.publication(name, marker.sequence)
          : undefined;
      recoverIceberg(table.metadata, stream, marker, confirmed, concurrent);
    },
    async append(group) {
      const appendOptions = (expectedSnapshotId: bigint | null) => ({
        snapshotSummary: { 'zerobus.stream': stream, 'zerobus.sequence': String(group.id) },
        expectedSnapshotId,
      });
      let version: string | undefined;
      if (remote) {
        await remote.catalog.transaction(
          remote.table,
          async (tx) => {
            version = check(tx.table, group);
            if (version) return;
            const options = appendOptions(tx.table.currentSnapshot()?.['snapshot-id'] ?? null);
            await writeRows(() => tx.append(group.rows, options));
            const staged = tx.table.currentSnapshot()!;
            version = db.icebergAttempt(group, staged['snapshot-id'], staged['sequence-number']);
            tx.updateProperties({ [stream]: group.id + ':' + version });
          },
          { retries: 0 },
        );
      } else {
        const table = await LocalTable.open(local!);
        version = check(table, group);
        if (version) return version;
        await table.transaction(async (tx) => {
          const options = appendOptions(table.currentSnapshot()?.['snapshot-id'] ?? null);
          await writeRows(() => tx.table.append(group.rows, options));
          const staged = tx.table.currentSnapshot()!;
          version = db.icebergAttempt(group, staged['snapshot-id'], staged['sequence-number']);
          await tx.table.updateProperties({ [stream]: group.id + ':' + version });
        });
      }
      if (!version) changed();
      return version;
    },
  };
}

export function resolveTarget(name: string, target: Target) {
  if (!target || typeof target !== 'object') invalid('Expected a table configuration for ' + name);
  if ('path' in target && (typeof target.path !== 'string' || !target.path.trim()))
    invalid('Supply a table path for ' + name);
  if (target.format === 'delta' && ('storage' in target || 'path' in target)) {
    return {
      format: 'delta' as const,
      storage: 'storage' in target ? target.storage : new FileStorage(resolve(target.path)),
    };
  }
  if (target.format === 'iceberg' && ('catalog' in target || 'path' in target)) return target;
  invalid('Supply an Iceberg or Delta table for ' + name);
}

export async function connect(name: string, target: Target, db: Checkpoint): Promise<Sink> {
  const source = resolveTarget(name, target);
  return source.format === 'delta' ? deltaSink(name, source.storage, db) : icebergSink(name, source, db);
}
