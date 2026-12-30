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
  deltaHash: string | null;
  icebergSequence: string | null;
}
export interface Group {
  id: number;
  entries: Entry[];
  rows: Row[];
  attempt: string | null;
  deltaHash: string | null;
  icebergSequence: string | null;
}
export interface Progress {
  sequence: bigint;
  version: string;
  deltaHash?: string | null;
  icebergSequence?: string | null;
}

// Read-only inspection can encounter a checkpoint from before these columns.
function hasColumn(db: DatabaseSync, name: string) {
  return Boolean(db.prepare("SELECT 1 FROM pragma_table_info('queue') WHERE name=?").get(name));
}
export interface Counts {
  requests: number;
  rows: number;
  bytes: number;
}

// Coalesced requests share a version. The first ID in the last committed
// group is the sequence stored on the table, even across older checkpoints.
export function lastConfirmed(db: DatabaseSync, name: string): Progress | undefined {
  let last: Progress | undefined;
  for (const row of db
    .prepare(
      `SELECT id,version,${hasColumn(db, 'deltaHash') ? 'deltaHash' : 'NULL'} AS deltaHash,
      ${hasColumn(db, 'icebergSequence') ? 'icebergSequence' : 'NULL'} AS icebergSequence
      FROM queue WHERE target=? AND version IS NOT NULL ORDER BY id DESC`,
    )
    .iterate(name)) {
    if (last && last.version !== row.version) break;
    last = {
      sequence: BigInt(row.id as number),
      version: String(row.version),
      deltaHash: row.deltaHash as string | null,
      icebergSequence: row.icebergSequence as string | null,
    };
  }
  return last;
}

export function firstPending(db: DatabaseSync, name: string) {
  const row = db
    .prepare(
      `SELECT groupId,attempt,${hasColumn(db, 'deltaHash') ? 'deltaHash' : 'NULL'} AS deltaHash,
      ${hasColumn(db, 'icebergSequence') ? 'icebergSequence' : "'legacy'"} AS icebergSequence
      FROM queue WHERE target=? AND version IS NULL ORDER BY id LIMIT 1`,
    )
    .get(name);
  if (row?.groupId == null) return;
  return {
    sequence: BigInt(row.groupId as number),
    attempt: row.attempt as string | null,
    deltaHash: row.deltaHash as string | null,
    icebergSequence: row.icebergSequence as string | null,
  };
}

// Older checkpoints may predate the first receipt and carry just a stream ID.
// In that case the first possible append is the commit after table creation.
export function deltaStart(db: DatabaseSync, name: string): bigint {
  if (!db.prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='delta_starts'").get()) return 0n;
  const saved = db.prepare('SELECT version FROM delta_starts WHERE target=?').get(name);
  return saved ? BigInt(String(saved.version)) : 0n;
}

export function pendingCounts(db: DatabaseSync, name?: string): Counts {
  return db
    .prepare(
      'SELECT count(*) requests, coalesce(sum(rowCount),0) AS rows, coalesce(sum(size),0) AS bytes FROM queue WHERE version IS NULL' +
        (name === undefined ? '' : ' AND target=?'),
    )
    .get(...(name === undefined ? [] : [name])) as unknown as Counts;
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
  readonly #confirmed = new Map<string, Progress>();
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
            'CREATE TABLE IF NOT EXISTS delta_starts (target TEXT PRIMARY KEY REFERENCES targets(name),version TEXT NOT NULL);' +
            'CREATE TABLE IF NOT EXISTS queue (' +
            'id INTEGER PRIMARY KEY AUTOINCREMENT,target TEXT NOT NULL REFERENCES targets(name),requestKey TEXT NOT NULL,' +
            'hash TEXT NOT NULL,rowCount INTEGER NOT NULL,size INTEGER NOT NULL,payload TEXT,version TEXT,' +
            'groupId INTEGER, individual INTEGER NOT NULL DEFAULT 0,attempt TEXT,deltaHash TEXT,icebergSequence TEXT,UNIQUE(target,requestKey));' +
            'CREATE INDEX IF NOT EXISTS pending ON queue(target,id) WHERE version IS NULL;' +
            'CREATE INDEX IF NOT EXISTS batches ON queue(groupId) WHERE groupId IS NOT NULL;' +
            'CREATE INDEX IF NOT EXISTS receipts ON queue(target,id) WHERE version IS NOT NULL;',
        );
        if (!hasColumn(db, 'deltaHash')) db.exec('ALTER TABLE queue ADD COLUMN deltaHash TEXT');
        if (!hasColumn(db, 'icebergSequence')) {
          // Older Iceberg writers could publish a formed group without ever
          // saving its snapshot ID. Preserve that distinction across restarts.
          db.exec(`BEGIN;
            ALTER TABLE queue ADD COLUMN icebergSequence TEXT;
            UPDATE queue SET icebergSequence='legacy' WHERE groupId=id AND attempt IS NULL
              AND target IN (SELECT name FROM targets WHERE identity LIKE 'iceberg:%');
            COMMIT;`);
        }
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
  bind(name: string, identity: string, deltaVersion?: bigint): string {
    const { changes } = this.#db
      .prepare('INSERT OR IGNORE INTO targets VALUES (?,?,?)')
      .run(name, identity, 'zerobus.' + randomUUID());
    // Only a newly allocated stream can safely skip the table's prior commits.
    // An interrupted bind uses the same conservative fallback as a legacy one.
    if (changes && deltaVersion !== undefined)
      this.#db.prepare('INSERT INTO delta_starts VALUES (?,?)').run(name, String(deltaVersion));
    const target = this.#db.prepare('SELECT * FROM targets WHERE name=?').get(name)!;
    if (target.identity !== identity) throw identityError(name);
    const last = lastConfirmed(this.#db, name);
    if (last) this.#confirmed.set(name, last);
    return String(target.stream);
  }
  confirmed(name: string) {
    return this.#confirmed.get(name);
  }
  deltaStart(name: string) {
    return deltaStart(this.#db, name);
  }
  firstPending(name: string) {
    return firstPending(this.#db, name);
  }
  publication(name: string, sequence: bigint) {
    if (sequence > Number.MAX_SAFE_INTEGER) return;
    const row = this.#db
      .prepare(
        'SELECT coalesce(version,attempt) AS publication,icebergSequence,deltaHash FROM queue WHERE target=? AND id=?',
      )
      .get(name, sequence);
    if (row?.publication == null) return;
    return {
      sequence,
      attempt: String(row.publication),
      icebergSequence: row.icebergSequence as string | null,
      deltaHash: row.deltaHash as string | null,
    };
  }
  pendingTargets(): string[] {
    return this.#db
      .prepare('SELECT DISTINCT target FROM queue WHERE version IS NULL')
      .all()
      .map((r) => String(r.target));
  }
  counts(): Counts {
    return pendingCounts(this.#db);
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
    return {
      id,
      entries,
      rows: entries.flatMap((e) => decodeRows(e.payload)),
      attempt: first.attempt,
      deltaHash: first.deltaHash,
      icebergSequence: first.icebergSequence,
    };
  }
  attempt(group: Group, version: string, deltaHash: string) {
    this.#db.prepare('UPDATE queue SET attempt=?,deltaHash=? WHERE id=?').run(version, deltaHash, group.id);
    group.attempt = version;
    group.deltaHash = deltaHash;
  }
  icebergAttempt(group: Group, snapshot: bigint, sequence: bigint | undefined) {
    const version = String(snapshot);
    const position = sequence === undefined ? null : String(sequence);
    this.#db
      .prepare('UPDATE queue SET attempt=?,icebergSequence=? WHERE id=?')
      .run(version, position, group.id);
    group.attempt = version;
    group.icebergSequence = position;
    return version;
  }
  complete(group: Group, version: string) {
    this.#db
      .prepare(
        'UPDATE queue SET version=?,payload=NULL,attempt=NULL,deltaHash=CASE WHEN id=groupId THEN ? END,groupId=NULL WHERE groupId=? AND version IS NULL',
      )
      .run(version, group.deltaHash, group.id);
    this.#confirmed.set(group.entries[0]!.target, {
      sequence: BigInt(group.id),
      version,
      deltaHash: group.deltaHash,
      icebergSequence: group.icebergSequence,
    });
  }
  invalid(group: Group) {
    // Split only at request boundaries. Persist both ordered halves in one
    // statement so a restart cannot recombine them or reuse a staged attempt.
    if (group.entries.length > 1) {
      const right = group.entries[Math.floor(group.entries.length / 2)]!.id;
      this.#db
        .prepare(
          'UPDATE queue SET groupId=CASE WHEN id>=? THEN ? ELSE groupId END,' +
            'attempt=NULL,icebergSequence=NULL,deltaHash=NULL WHERE groupId=?',
        )
        .run(right, right, group.id);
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
