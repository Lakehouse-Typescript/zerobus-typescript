import { randomUUID } from 'node:crypto';
import { mkdirSync, realpathSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { decodeRows, type Receipt, type Row } from './codec.js';
import { ZerobusError } from './errors.js';

export interface Entry {
  id: number;
  target: string;
  requestKey: string;
  hash: string;
  rowCount: number;
  size: number;
  version: string | null;
}
interface Pending extends Entry {
  payload: string;
  groupId: number | null;
  individual: number;
  attempt: string | null;
}
export interface Group {
  id: number;
  entries: Entry[];
  rows: Row[];
  attempt: string | null;
}
interface Counts {
  requests: number;
  rows: number;
  bytes: number;
}
function identityError(name: string) {
  return new ZerobusError(
    'TARGET_CHANGED',
    'Table identity changed for ' + name + '. Use a new target name or restore the original table.',
  );
}
export class Checkpoint {
  readonly #db: DatabaseSync;
  readonly #lock: DatabaseSync;
  constructor(path: string) {
    const filename = resolve(path);
    mkdirSync(dirname(filename), { recursive: true });
    const db = (this.#db = new DatabaseSync(filename));
    // The second database holds an OS-backed writer lock for the process lifetime.
    // The journal stays available for short, durable commits between async writes.
    try {
      this.#lock = new DatabaseSync(realpathSync(filename) + '.lock');
      try {
        this.#lock.exec('BEGIN EXCLUSIVE');
      } catch (cause) {
        this.#lock.close();
        throw new ZerobusError('CHECKPOINT_BUSY', 'This checkpoint already has a writer.', { cause });
      }
      try {
        db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;');
        db.exec(
          'CREATE TABLE IF NOT EXISTS targets (name TEXT PRIMARY KEY, identity TEXT NOT NULL, stream TEXT NOT NULL);' +
            'CREATE TABLE IF NOT EXISTS queue (' +
            'id INTEGER PRIMARY KEY AUTOINCREMENT,target TEXT NOT NULL REFERENCES targets(name),requestKey TEXT NOT NULL,' +
            'hash TEXT NOT NULL,rowCount INTEGER NOT NULL,size INTEGER NOT NULL,payload TEXT,version TEXT,' +
            'groupId INTEGER, individual INTEGER NOT NULL DEFAULT 0,attempt TEXT,UNIQUE(target,requestKey));' +
            'CREATE INDEX IF NOT EXISTS pending ON queue(target,id) WHERE version IS NULL;CREATE INDEX IF NOT EXISTS batches ON queue(groupId) WHERE groupId IS NOT NULL;',
        );
      } catch (error) {
        this.#lock.close();
        throw error;
      }
    } catch (error) {
      db.close();
      throw error;
    }
  }

  close() {
    try {
      this.#db.close();
    } finally {
      this.#lock.close();
    }
  }
  bind(name: string, identity: string): string {
    this.#db
      .prepare('INSERT OR IGNORE INTO targets VALUES (?,?,?)')
      .run(name, identity, 'zerobus.' + randomUUID());
    const target = this.#db.prepare('SELECT * FROM targets WHERE name=?').get(name)!;
    if (target.identity !== identity) throw identityError(name);
    return String(target.stream);
  }
  pendingTargets(): string[] {
    return this.#db
      .prepare('SELECT DISTINCT target FROM queue WHERE version IS NULL')
      .all()
      .map((r) => String(r.target));
  }
  counts(): Counts {
    return this.#db
      .prepare(
        'SELECT count(*) requests, coalesce(sum(rowCount),0) AS rows, coalesce(sum(size),0) AS bytes FROM queue WHERE version IS NULL',
      )
      .get() as unknown as Counts;
  }
  get(target: string, key: string): Entry | undefined {
    return this.#db
      .prepare(
        'SELECT id,target,requestKey,hash,rowCount,size,version FROM queue WHERE target=? AND requestKey=?',
      )
      .get(target, key) as unknown as Entry | undefined;
  }
  enqueue(
    target: string,
    key: string,
    hash: string,
    rowCount: number,
    size: number,
    payload: string,
  ): number {
    const { lastInsertRowid } = this.#db
      .prepare('INSERT INTO queue(target,requestKey,hash,rowCount,size,payload) VALUES(?,?,?,?,?,?)')
      .run(target, key, hash, rowCount, size, payload);
    return Number(lastInsertRowid);
  }
  next(target: string, maxRows: number, maxBytes: number): Group | undefined {
    // Select a stable prefix. If publication was interrupted, preserve its exact
    // membership even when the operator has changed the batch limits.
    const entries: Pending[] = [];
    let bytes = 0,
      rows = 0;
    for (const record of this.#db
      .prepare('SELECT * FROM queue WHERE version IS NULL AND target=? ORDER BY id')
      .iterate(target)) {
      const item = record as unknown as Pending;
      const first = entries[0];
      if (
        first &&
        (first.groupId !== item.groupId ||
          (!first.groupId &&
            (first.individual ||
              item.individual ||
              rows + item.rowCount > maxRows ||
              bytes + item.size > maxBytes)))
      )
        break;
      entries.push(item);
      bytes += item.size;
      rows += item.rowCount;
    }
    const first = entries[0];
    if (!first) return;
    const id = first.id;
    if (first.groupId === null) {
      this.#db
        .prepare('UPDATE queue SET groupId=? WHERE target=? AND version IS NULL AND id BETWEEN ? AND ?')
        .run(id, target, id, entries.at(-1)!.id);
    }
    return { id, entries, rows: entries.flatMap((e) => decodeRows(e.payload)), attempt: first.attempt };
  }
  attempt(group: Group, version: string) {
    this.#db.prepare('UPDATE queue SET attempt=? WHERE id=?').run(version, group.id);
    group.attempt = version;
  }
  complete(group: Group, version: string) {
    this.#db
      .prepare(
        'UPDATE queue SET version=?,payload=NULL,attempt=NULL,groupId=NULL WHERE groupId=? AND version IS NULL',
      )
      .run(version, group.id);
  }
  invalid(group: Group) {
    // A malformed request may have been coalesced with valid ones. Retry its
    // neighbors individually before rejecting a single invalid submission.
    if (group.entries.length > 1) {
      this.#db
        .prepare('UPDATE queue SET groupId=NULL,individual=1,attempt=NULL WHERE groupId=?')
        .run(group.id);
    } else {
      this.#db.prepare('DELETE FROM queue WHERE id=? AND version IS NULL').run(group.id);
    }
  }
}

export function receipt(item: Entry, version: string, duplicate: boolean): Receipt {
  return {
    target: item.target,
    idempotencyKey: item.requestKey,
    rowCount: item.rowCount,
    version,
    duplicate,
  };
}
