import { constants } from 'node:fs';
import { copyFile, mkdtemp, realpath, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { pathToFileURL } from 'node:url';
import { openTable } from 'delta-typescript';
import type { ZerobusOptions } from './bus.js';
import { firstPending, lastConfirmed, pendingCounts, type Counts } from './checkpoint.js';
import { checkTarget } from './codec.js';
import { ZerobusError } from './errors.js';
import { checkSequence, deltaHistory, HistoryConflict, icebergMarker, verifyIceberg } from './history.js';
import { icebergSource, resolveTarget, type Target } from './targets.js';

const actions = {
  ready: 'Start the writer with this checkpoint.',
  queued: 'Start the writer to publish the queued requests.',
  published: 'Start the writer to recover the published group’s receipts and drain the remaining queue.',
  unbound: 'Confirm this is a new target before starting the writer to register it.',
  'missing-target': 'Add the original target to the configuration to recover its pending requests.',
  'target-changed': 'Point this target at the original table. Use a new name for a replacement table.',
  'table-behind': 'Restore the table history containing the latest confirmed receipt and its stream marker.',
  'checkpoint-behind': 'Restore the newer checkpoint that recorded the table’s ingestion sequence.',
  'history-mismatch':
    'Restore the table and checkpoint from the same backup and verify their stream history.',
  unavailable: 'Check table access and retained transaction logs, then inspect again.',
};

export type RecoveryStatus = keyof typeof actions;
export interface TargetInspection {
  target: string;
  status: RecoveryStatus;
  action: string;
  /** The latest group acknowledged in SQLite, with decimal identifiers. */
  confirmed: { sequence: string; version: string } | null;
  /** Current Delta version or Iceberg snapshot, including unrelated writes. */
  tableVersion: string | null;
  /** Delta transaction markers carry a sequence only. Iceberg also records the snapshot. */
  marker: { sequence: string; version: string | null } | null;
  pending: Counts & {
    group: { sequence: string; requests: number; attemptedVersion: string | null } | null;
  };
  /** Original version to acknowledge after an interrupted publication. */
  publishedVersion: string | null;
}
export interface CheckpointInspection {
  ok: boolean;
  targets: TargetInspection[];
}

async function fileSize(path: string) {
  try {
    return (await stat(path)).size;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
  }
}

// SQLite can create WAL sidecars even on a read-only connection. A clean
// checkpoint supports immutable reads. Replay crash journals only on a private
// copy, leaving the original database and all of its sidecars untouched.
async function snapshot<T>(path: string, inspect: (db: DatabaseSync) => Promise<T>) {
  const file = await realpath(path);
  const lockPath = file + '.lock';
  const lock =
    (await fileSize(lockPath)) === undefined ? undefined : new DatabaseSync(lockPath, { readOnly: true });
  let directory: string | undefined;
  try {
    try {
      lock?.exec('BEGIN; SELECT count(*) FROM sqlite_schema');
    } catch (cause) {
      if ((cause as { errcode?: number }).errcode !== 5) throw cause;
      throw new ZerobusError('CHECKPOINT_BUSY', 'Stop the checkpoint writer before inspecting it.');
    }
    const journals: string[] = [];
    for (const suffix of ['-wal', '-journal']) if (await fileSize(file + suffix)) journals.push(suffix);
    let db: DatabaseSync;
    if (journals.length) {
      directory = await mkdtemp(join(tmpdir(), 'zerobus-inspect-'));
      const copy = join(directory, 'checkpoint.sqlite');
      for (const suffix of ['', ...journals])
        await copyFile(file + suffix, copy + suffix, constants.COPYFILE_FICLONE);
      db = new DatabaseSync(copy);
    } else {
      db = new DatabaseSync(pathToFileURL(file).href + '?immutable=1', { readOnly: true });
    }
    try {
      db.exec('PRAGMA query_only=ON');
      const result = await inspect(db);
      if (!lock && (await fileSize(lockPath)) !== undefined)
        throw new ZerobusError('CHECKPOINT_BUSY', 'Stop the checkpoint writer and inspect again.');
      return result;
    } finally {
      db.close();
    }
  } finally {
    lock?.close();
    if (directory) await rm(directory, { recursive: true, force: true });
  }
}

async function inspectTarget(
  db: DatabaseSync,
  name: string,
  target: Target | undefined,
): Promise<TargetInspection> {
  const saved = db.prepare('SELECT identity,stream FROM targets WHERE name=?').get(name);
  const confirmed = lastConfirmed(db, name);
  const group = firstPending(db, name);
  const report: Omit<TargetInspection, 'status' | 'action'> = {
    target: name,
    confirmed: confirmed ? { sequence: String(confirmed.sequence), version: confirmed.version } : null,
    tableVersion: null,
    marker: null,
    publishedVersion: null,
    pending: {
      ...pendingCounts(db, name),
      group: group
        ? {
            sequence: String(group.sequence),
            requests: Number(
              db
                .prepare('SELECT count(*) n FROM queue WHERE target=? AND version IS NULL AND groupId=?')
                .get(name, group.sequence)!.n,
            ),
            attemptedVersion: group.attempt,
          }
        : null,
    },
  };
  const result = (status: RecoveryStatus) => ({ ...report, status, action: actions[status] });
  if (!target) return result('missing-target');
  const source = resolveTarget(name, target);
  try {
    if (source.format === 'delta') {
      const table = await openTable(source.storage);
      report.tableVersion = String(table.version);
      if (!saved) return result('unbound');
      if (saved.identity !== 'delta:' + table.metadata.id) return result('target-changed');
      const stream = String(saved.stream);
      const marker = table.transactionVersion(stream);
      if (marker !== undefined) report.marker = { sequence: String(marker), version: null };
      const history = deltaHistory(source.storage, stream);
      await history.verify(table, confirmed);
      checkSequence(confirmed, marker, group?.sequence);
      if (group)
        report.publishedVersion = (await history.published(table, group.sequence, group.attempt)) ?? null;
    } else {
      const table = await icebergSource(source).open();
      const head = table.currentSnapshot();
      if (head) report.tableVersion = String(head['snapshot-id']);
      if (!table.uuid()) return result('unavailable');
      if (!saved) return result('unbound');
      if (saved.identity !== 'iceberg:' + table.uuid()) return result('target-changed');
      const marker = icebergMarker(table.properties()[String(saved.stream)]);
      if (marker) report.marker = { sequence: String(marker.sequence), version: marker.version };
      verifyIceberg(marker, confirmed);
      checkSequence(confirmed, marker?.sequence, group?.sequence);
      if (marker && marker.sequence === group?.sequence) report.publishedVersion = marker.version;
    }
    if (report.publishedVersion !== null) return result('published');
    return result(report.pending.requests ? 'queued' : 'ready');
  } catch (error) {
    // Provider errors can contain credentials, object paths or request details.
    return result(error instanceof HistoryConflict ? error.reason : 'unavailable');
  }
}

export async function inspectCheckpoint(options: ZerobusOptions): Promise<CheckpointInspection> {
  const configured = new Map(Object.entries(options.targets));
  for (const name of configured.keys()) checkTarget(name);
  try {
    return await snapshot(options.checkpoint, async (db) => {
      const names = new Set(configured.keys());
      for (const row of db
        .prepare('SELECT DISTINCT target FROM queue WHERE version IS NULL ORDER BY target')
        .all())
        names.add(String(row.target));
      const targets: TargetInspection[] = [];
      for (const name of names) targets.push(await inspectTarget(db, name, configured.get(name)));
      return {
        ok: targets.every(({ status }) => ['ready', 'queued', 'published', 'unbound'].includes(status)),
        targets,
      };
    });
  } catch (error) {
    if (error instanceof ZerobusError) throw error;
    throw new ZerobusError(
      'UNAVAILABLE',
      'Check the path and restore a readable Zerobus checkpoint with its SQLite sidecars.',
    );
  }
}
