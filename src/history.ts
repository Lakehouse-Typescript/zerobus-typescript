import type { DeltaStorage, DeltaTable } from 'delta-typescript';
import type { LocalTable } from 'iceberg-typescript/table';
import type { Group, Progress } from './checkpoint.js';
import { digest } from './codec.js';
import { ZerobusError } from './errors.js';

export class HistoryConflict extends ZerobusError {
  constructor(
    readonly reason: 'checkpoint-behind' | 'table-behind' | 'history-mismatch',
    readonly action?: string,
  ) {
    super(
      'TARGET_CHANGED',
      action ?? 'Table ingestion history changed. Restore the matching table and checkpoint.',
    );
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

function verifyIceberg(marker: Progress | undefined, confirmed: Progress | undefined) {
  if (!confirmed) return;
  if (!marker || marker.sequence < confirmed.sequence) throw new HistoryConflict('table-behind');
  if (marker.sequence === confirmed.sequence && marker.version !== confirmed.version)
    throw new HistoryConflict('history-mismatch');
}

type IcebergAttempt = Pick<Group, 'attempt' | 'icebergSequence'> & { sequence: bigint };

function inconsistentIcebergHistory(): never {
  throw new HistoryConflict(
    'history-mismatch',
    'Restore the Iceberg stream property and matching snapshot before resuming.',
  );
}

export function recoverIceberg(
  metadata: LocalTable['metadata'],
  stream: string,
  marker: Progress | undefined,
  confirmed: Progress | undefined,
  pending: IcebergAttempt | undefined,
) {
  verifyIceberg(marker, confirmed);
  checkSequence(confirmed, marker?.sequence, pending?.sequence);
  const published = marker && marker.sequence === pending?.sequence ? marker.version : undefined;
  if (pending?.icebergSequence === 'legacy')
    throw new HistoryConflict(
      'history-mismatch',
      'Reconcile the pending group with its original Iceberg snapshot and restore the corresponding checkpoint before resuming.',
    );
  if (published && published !== pending?.attempt)
    throw new HistoryConflict(
      'history-mismatch',
      'Match the pending group with its original Iceberg snapshot and checkpoint before resuming.',
    );

  // A restored property can point behind a retained publication. Check the
  // stream summary even if a later snapshot belongs to a different writer.
  const position = pending?.icebergSequence == null ? undefined : BigInt(pending.icebergSequence);
  const attemptedId = pending?.attempt == null ? undefined : BigInt(pending.attempt);
  const markerId = marker && BigInt(marker.version);
  const confirmedPosition =
    confirmed?.icebergSequence == null ? undefined : BigInt(confirmed.icebergSequence);
  const confirmedId = confirmed && BigInt(confirmed.version);
  const latest = metadata['last-sequence-number'];
  if (confirmedPosition !== undefined && confirmedPosition > (latest ?? 0n))
    throw new HistoryConflict('table-behind');
  let occupied = false;
  for (const snapshot of metadata.snapshots ?? []) {
    const id = snapshot['snapshot-id'];
    const slot = snapshot['sequence-number'];
    const summary = snapshot.summary;
    const own = summary?.['zerobus.stream'] === stream;
    const sequence = summary?.['zerobus.sequence'];
    if (
      confirmedPosition !== undefined &&
      confirmedPosition > 0n &&
      (slot === confirmedPosition) !== (id === confirmedId)
    )
      inconsistentIcebergHistory();
    if (position !== undefined && slot === position) {
      if (published && id !== attemptedId) inconsistentIcebergHistory();
      occupied = true;
    }
    if (id === attemptedId && (!published || (position !== undefined && slot !== position)))
      inconsistentIcebergHistory();
    if (marker && id === markerId && (!own || sequence !== String(marker.sequence)))
      throw new HistoryConflict('history-mismatch');
    if (!own) continue;
    if (!marker || !sequence || !/^\d+$/.test(sequence)) inconsistentIcebergHistory();
    const observed = BigInt(sequence);
    if (
      observed > marker.sequence ||
      (observed === marker.sequence && id !== markerId) ||
      (observed === confirmed?.sequence && id !== confirmedId)
    )
      inconsistentIcebergHistory();
  }
  if (published && position !== undefined && position > (latest ?? 0n))
    throw new HistoryConflict('table-behind');
  if (!published && attemptedId !== undefined) {
    // On a commit conflict another snapshot may have taken our sequence
    // number. An expired slot leaves the outcome ambiguous.
    if (position === undefined || position === 0n)
      throw new HistoryConflict(
        'history-mismatch',
        'Verify the original Iceberg v1 snapshot and stream property before retrying this group.',
      );
    if (latest === undefined || latest < position - 1n) throw new HistoryConflict('table-behind');
    if (latest >= position && !occupied)
      throw new HistoryConflict(
        'history-mismatch',
        'Restore the attempted Iceberg snapshot history before retrying this group.',
      );
  }
  return published;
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
    previousBytes?: Uint8Array,
    concurrent?: (sequence: bigint) => Attempt | undefined,
  ) {
    await verify(table, confirmed, previousBytes);
    const marker = table.transactionVersion(appId);
    const base = confirmed ? BigInt(confirmed.version) : start;
    if (table.version < base) throw new HistoryConflict('table-behind');
    if (pending?.attempt != null) {
      const expected = BigInt(pending.attempt);
      if (expected <= base) throw new HistoryConflict('history-mismatch');
      if (expected > table.version + 1n) throw new HistoryConflict('table-behind');
    }
    if (marker !== undefined) {
      // A receipt lookup can overlap one or more writes. Match an advanced
      // marker to a local publication before accepting its sequence.
      const expected = pending ?? (marker !== confirmed?.sequence ? concurrent?.(marker) : undefined);
      checkSequence(confirmed, marker, expected?.sequence);
      return expected && published(table, expected);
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
        const expected = pending ?? concurrent?.(commit.sequence);
        if (commit.sequence !== expected?.sequence) throw new HistoryConflict('checkpoint-behind');
        if (expected.attempt !== commit.version) throw new HistoryConflict('history-mismatch');
        matchHash(commit, expected.deltaHash);
        recovered = commit;
      }
    }
    return recovered;
  }
  return { recover };
}
