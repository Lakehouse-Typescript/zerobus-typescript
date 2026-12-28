import type { DeltaStorage, DeltaTable } from 'delta-typescript';
import type { Progress } from './checkpoint.js';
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

export function deltaHistory(storage: DeltaStorage, appId: string) {
  async function hasTransaction(version: string, sequence: bigint) {
    const path = '_delta_log/' + version.padStart(20, '0') + '.json';
    const raw = await storage.read(path);
    for (const line of new TextDecoder('utf8', { fatal: true }).decode(raw).split('\n')) {
      if (!line.trim()) continue;
      const { txn } = JSON.parse(line);
      if (txn?.appId === appId && String(txn.version) === String(sequence)) return true;
    }
    return false;
  }
  return {
    async verify(table: DeltaTable, confirmed: Progress | undefined) {
      if (!confirmed) return;
      if (table.version < BigInt(confirmed.version)) throw new HistoryConflict('table-behind');
      const marker = table.transactionVersion(appId);
      // Transaction retention can be shorter than log retention. Check the exact
      // commit when the latest snapshot no longer carries our transaction.
      if (marker === undefined) {
        if (!(await hasTransaction(confirmed.version, confirmed.sequence)))
          throw new HistoryConflict('history-mismatch');
      } else if (marker < confirmed.sequence) throw new HistoryConflict('table-behind');
    },
    async published(table: DeltaTable, sequence: bigint, attempt: string | null) {
      const previous = table.transactionVersion(appId);
      if (previous !== undefined && previous > sequence) throw new HistoryConflict('checkpoint-behind');
      if (attempt !== null) {
        const expected = BigInt(attempt);
        if (table.version < expected - 1n) throw new HistoryConflict('table-behind');
        if (previous === sequence || (table.version >= expected && (await hasTransaction(attempt, sequence))))
          return attempt;
      } else if (previous === sequence) throw new HistoryConflict('history-mismatch');
    },
  };
}
