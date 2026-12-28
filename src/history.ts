import type { DeltaStorage, DeltaTable } from 'delta-typescript';
import type { Group, Progress } from './checkpoint.js';
import { digest } from './codec.js';
import { ZerobusError } from './errors.js';

export class HistoryConflict extends ZerobusError {
  constructor(readonly reason: 'checkpoint-behind' | 'table-behind' | 'history-mismatch') {
    super('TARGET_CHANGED', 'Table ingestion history changed. Restore the matching table and checkpoint.');
  }
}

// At startup the table can be ahead by exactly one in-flight publication.
export function checkSequence(
  confirmed: Progress | undefined,
  marker: bigint | undefined,
  pending: bigint | undefined,
) {
  if (marker !== undefined && marker !== confirmed?.sequence && marker !== pending)
    throw new HistoryConflict('checkpoint-behind');
}

export function icebergMarker(value: string | undefined): Progress | undefined {
  if (value === undefined) return;
  const match = /^(\d+):(\d+)$/.exec(value);
  if (!match) throw new HistoryConflict('history-mismatch');
  return { sequence: BigInt(match[1]!), version: match[2]! };
}

export function verifyIceberg(marker: Progress | undefined, confirmed: Progress | undefined) {
  if (!confirmed) return;
  if (!marker || marker.sequence < confirmed.sequence) throw new HistoryConflict('table-behind');
  if (marker.sequence === confirmed.sequence && marker.version !== confirmed.version)
    throw new HistoryConflict('history-mismatch');
}

type Attempt = Pick<Group, 'attempt' | 'deltaHash'> & { sequence: bigint };
interface Publication {
  version: string;
  sequence: bigint;
  deltaHash: string;
}

export function deltaLogPath(version: string) {
  return '_delta_log/' + version.padStart(20, '0') + '.json';
}

function matchHash(publication: Publication, expected: string | null | undefined) {
  if (expected != null && publication.deltaHash !== expected) throw new HistoryConflict('history-mismatch');
}

export function deltaHistory(storage: DeltaStorage, appId: string) {
  async function transactionAt(version: string, bytes?: Uint8Array): Promise<Publication | undefined> {
    try {
      const raw = bytes ?? (await storage.read(deltaLogPath(version)));
      const text = new TextDecoder('utf8', { fatal: true }).decode(raw);
      if (!text.trim()) throw new Error('Empty Delta commit');
      let sequence: bigint | undefined;
      for (const line of text.split('\n')) {
        if (!line.trim()) continue;
        const { txn } = JSON.parse(line);
        if (txn?.appId !== appId) continue;
        if (sequence !== undefined || !Number.isSafeInteger(txn.version))
          throw new Error('Invalid Delta transaction sequence');
        sequence = BigInt(txn.version);
      }
      if (sequence !== undefined) return { version, sequence, deltaHash: digest(raw) };
    } catch (cause) {
      throw new ZerobusError(
        'UNAVAILABLE',
        'Restore the Delta transaction log to verify ingestion history.',
        { cause },
      );
    }
  }

  async function verify(table: DeltaTable, confirmed: Progress | undefined, bytes?: Uint8Array) {
    if (!confirmed) return;
    if (table.version < BigInt(confirmed.version)) throw new HistoryConflict('table-behind');
    const marker = table.transactionVersion(appId);
    if (marker !== undefined && marker < confirmed.sequence) throw new HistoryConflict('table-behind');
    // A fork can reuse the same stream and sequence, even at the same version.
    const commit = await transactionAt(confirmed.version, bytes);
    if (commit?.sequence !== confirmed.sequence) throw new HistoryConflict('history-mismatch');
    matchHash(commit, confirmed.deltaHash);
  }

  async function published(table: DeltaTable, pending: Attempt) {
    const { sequence, attempt } = pending;
    const previous = table.transactionVersion(appId);
    if (previous !== undefined && previous > sequence) throw new HistoryConflict('checkpoint-behind');
    if (attempt !== null) {
      const expected = BigInt(attempt);
      if (table.version < expected - 1n) throw new HistoryConflict('table-behind');
      if (table.version >= expected) {
        const commit = await transactionAt(attempt);
        if (commit?.sequence === sequence) {
          matchHash(commit, pending.deltaHash);
          return commit;
        }
      }
    }
    if (previous === sequence) throw new HistoryConflict('history-mismatch');
  }

  async function recover(
    table: DeltaTable,
    confirmed: Progress | undefined,
    pending: Attempt | undefined,
    start: bigint,
  ) {
    await verify(table, confirmed);
    const marker = table.transactionVersion(appId);
    const base = confirmed ? BigInt(confirmed.version) : start;
    if (table.version < base) throw new HistoryConflict('table-behind');
    if (pending?.attempt != null) {
      const expected = BigInt(pending.attempt);
      if (expected <= base) throw new HistoryConflict('history-mismatch');
      if (expected > table.version + 1n) throw new HistoryConflict('table-behind');
    }
    if (marker !== undefined) {
      checkSequence(confirmed, marker, pending?.sequence);
      return pending && published(table, pending);
    }

    // Read a bounded range concurrently, then examine it in version order.
    // A missing later file must not hide an earlier conflicting publication.
    let recovered: Publication | undefined;
    let version = base + 1n;
    while (version <= table.version) {
      const reads = [];
      while (reads.length < 8 && version <= table.version) reads.push(transactionAt(String(version++)));
      for (const result of await Promise.allSettled(reads)) {
        if (result.status === 'rejected') throw result.reason;
        const commit = result.value;
        if (!commit) continue;
        if (commit.sequence !== pending?.sequence) throw new HistoryConflict('checkpoint-behind');
        if (pending.attempt !== commit.version) throw new HistoryConflict('history-mismatch');
        matchHash(commit, pending.deltaHash);
        recovered = commit;
      }
    }
    return recovered;
  }
  return { verify, published, recover };
}
