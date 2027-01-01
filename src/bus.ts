import { setTimeout as sleep } from 'node:timers/promises';
import { Checkpoint, receipt, type Entry, type Group } from './checkpoint.js';
import { checkKey, checkTarget, digest, encodeRows, type IngestOptions, type Receipt } from './codec.js';
import { bounded, failure, invalid, ZerobusError } from './errors.js';
import { serve, type ListenOptions, type ZerobusServer } from './server.js';
import { connect, type Sink, type Target } from './targets.js';
import { inspectCheckpoint, type CheckpointInspection } from './inspect.js';

export interface ZerobusOptions<Name extends string = string> {
  readonly checkpoint: string;
  readonly targets: Readonly<Record<Name, Target>>;
  /** Delay the first write on an idle target so small requests can share a commit. */
  readonly lingerMs?: number;
  readonly maxBatchRows?: number;
  readonly maxBatchBytes?: number;
  readonly maxPendingRequests?: number;
  readonly maxPendingBytes?: number;
  readonly retries?: number;
}

interface Waiter {
  target: string;
  promise: Promise<Receipt>;
  resolve: (value: Receipt) => void;
  reject: (reason: unknown) => void;
  duplicate: boolean;
}
export interface Stats {
  pendingRequests: number;
  pendingBytes: number;
  pendingRows: number;
  commits: number;
  committedRows: number;
  duplicates: number;
  rejected: number;
  retries: number;
}

function checkOptions(options: ZerobusOptions) {
  if (
    !options ||
    typeof options.checkpoint !== 'string' ||
    !options.checkpoint.trim() ||
    options.checkpoint === ':memory:'
  )
    invalid('Provide a durable SQLite checkpoint path.');
  if (!options.targets || !Object.keys(options.targets).length) invalid('Supply at least one target.');
}

export class Zerobus<TargetName extends string = string> {
  readonly #db: Checkpoint;
  readonly #sinks = new Map<string, Sink>();
  readonly #waiters = new Map<number, Waiter>();
  readonly #timers = new Map<string, NodeJS.Timeout>();
  readonly #workers = new Map<string, Promise<void>>();
  readonly #servers = new Set<Promise<ZerobusServer>>();
  readonly #linger: number;
  readonly #maxRequests: number;
  readonly #maxBytes: number;
  readonly #maxRows: number;
  readonly #retries: number;
  readonly #stats: Stats;
  #closing?: Promise<void>;
  readonly maxBatchBytes: number;
  private constructor(options: ZerobusOptions) {
    checkOptions(options);
    this.#linger = bounded(options.lingerMs ?? 5, 'lingerMs', 0);
    this.#maxRequests = bounded(options.maxPendingRequests ?? 1000, 'maxPendingRequests');
    this.#maxBytes = bounded(options.maxPendingBytes ?? 64 * 1024 * 1024, 'maxPendingBytes');
    this.maxBatchBytes = bounded(
      options.maxBatchBytes ?? Math.min(this.#maxBytes, 4 * 1024 * 1024),
      'maxBatchBytes',
      1,
      Math.min(this.#maxBytes, 256 * 1024 * 1024),
    );
    this.#maxRows = bounded(options.maxBatchRows ?? 10000, 'maxBatchRows');
    this.#retries = bounded(options.retries ?? 3, 'retries', 0, 20);
    this.#db = new Checkpoint(options.checkpoint);
    const { rows, requests, bytes } = this.#db.counts();
    this.#stats = {
      pendingRequests: requests,
      pendingRows: rows,
      pendingBytes: bytes,
      commits: 0,
      committedRows: 0,
      duplicates: 0,
      rejected: 0,
      retries: 0,
    };
  }

  /** Compare a stopped checkpoint with its tables before resuming ingestion. */
  static async inspect(options: ZerobusOptions): Promise<CheckpointInspection> {
    checkOptions(options);
    return inspectCheckpoint(options);
  }

  static async open<Name extends string>(options: ZerobusOptions<Name>): Promise<Zerobus<Name>> {
    const bus = new Zerobus<Name>(options);
    try {
      for (const [name, target] of Object.entries<Target>(options.targets)) {
        checkTarget(name);
        bus.#sinks.set(name, await connect(name, target, bus.#db));
      }
      for (const target of bus.#db.pendingTargets()) bus.#check(target);
      await bus.flush();
      return bus;
    } catch (error) {
      bus.#db.close();
      throw error;
    }
  }
  stats(): Stats {
    return { ...this.#stats };
  }

  #check(target: string) {
    if (this.#closing) throw new ZerobusError('CLOSED', 'This writer is closing.');
    checkTarget(target);
    if (!this.#sinks.has(target)) throw new ZerobusError('UNKNOWN_TARGET', 'Unknown ingestion target.');
  }

  // A stable target name can point at a different table after a drop and create.
  // Read fresh metadata before returning any stored acknowledgement.
  async #replay(item: Entry, version: string): Promise<Receipt> {
    try {
      await this.#sinks.get(item.target)!.verifyIdentity();
    } catch (error) {
      throw failure(error);
    }
    return receipt(item, version, true);
  }

  getReceipt<Name extends TargetName>(
    target: Name,
    idempotencyKey: string,
  ): Promise<Receipt<Name> | undefined>;
  async getReceipt(target: string, idempotencyKey: string): Promise<Receipt | undefined> {
    this.#check(target);
    checkKey(idempotencyKey);
    const item = this.#db.get(target, idempotencyKey);
    if (item?.version) return this.#replay(item, item.version);
  }

  ingest<Name extends TargetName>(
    target: Name,
    rows: readonly object[],
    options: IngestOptions,
  ): Promise<Receipt<Name>>;
  async ingest(target: string, rows: readonly object[], options: IngestOptions): Promise<Receipt> {
    this.#check(target);
    const key = options?.idempotencyKey;
    checkKey(key);
    if (rows?.length > this.#maxRows)
      throw new ZerobusError('TOO_LARGE', 'The request exceeds maxBatchRows.');
    const payload = encodeRows(rows);
    const size = Buffer.byteLength(payload);
    if (size > this.maxBatchBytes) throw new ZerobusError('TOO_LARGE', 'The request exceeds maxBatchBytes.');
    const hash = digest(payload);
    const previous = this.#db.get(target, key);
    let id: number;
    if (previous) {
      if (previous.hash !== hash)
        throw new ZerobusError('KEY_CONFLICT', 'This key already identifies a different payload.');
      this.#stats.duplicates++;
      if (previous.version) return this.#replay(previous, previous.version);
      id = previous.id;
      const waiter = this.#waiters.get(id);
      if (waiter) return waiter.promise.then((result) => ({ ...result, duplicate: true }));
    } else {
      if (
        this.#stats.pendingRequests >= this.#maxRequests ||
        this.#stats.pendingBytes + size > this.#maxBytes
      )
        throw new ZerobusError('OVERLOADED', 'Ingestion queue is full. Retry with the same key.');
      id = this.#db.enqueue(target, key, hash, rows.length, size, payload);
      this.#stats.pendingRequests++;
      this.#stats.pendingBytes += size;
      this.#stats.pendingRows += rows.length;
    }
    const deferred = Promise.withResolvers<Receipt>();
    this.#waiters.set(id, { target, ...deferred, duplicate: Boolean(previous) });
    if (!this.#timers.has(target) && !this.#workers.has(target)) {
      this.#timers.set(
        target,
        setTimeout(() => {
          void this.#start(target).catch(() => {});
        }, this.#linger),
      );
    }
    return deferred.promise;
  }

  #start(target: string): Promise<void> {
    clearTimeout(this.#timers.get(target));
    this.#timers.delete(target);
    const active = this.#workers.get(target);
    if (active) return active;
    const worker = this.#drain(target);
    this.#workers.set(target, worker);
    return worker;
  }
  #settle(item: Entry, version: string | null, error?: unknown) {
    const waiter = this.#waiters.get(item.id);
    this.#waiters.delete(item.id);
    this.#stats.pendingRequests--;
    this.#stats.pendingBytes -= item.size;
    this.#stats.pendingRows -= item.rowCount;
    if (!version) {
      this.#stats.rejected++;
      waiter?.reject(
        new ZerobusError('INVALID_ARGUMENT', 'Row validation failed against the target schema.', {
          cause: error,
        }),
      );
    } else if (waiter) waiter.resolve(receipt(item, version, waiter.duplicate));
  }
  async #publish(sink: Sink, group: Group): Promise<string | undefined> {
    for (let retry = 0; ; retry++) {
      try {
        return await sink.append(group);
      } catch (error) {
        if (error instanceof ZerobusError && error.code === 'INVALID_ARGUMENT') {
          this.#db.invalid(group);
          if (group.entries.length === 1) this.#settle(group.entries[0]!, null, error);
          return;
        }
        const failureInfo = failure(error);
        if (!failureInfo.retryable || retry >= this.#retries) throw failureInfo;
        this.#stats.retries++;
        await sleep(Math.min(1000, 25 * 2 ** retry));
      }
    }
  }
  async #drain(target: string) {
    // Register the worker before advancing any asynchronous table I/O.
    await Promise.resolve();
    try {
      const sink = this.#sinks.get(target)!;
      for (;;) {
        const group = this.#db.next(target, this.#maxRows, this.maxBatchBytes);
        if (!group) return;
        const version = await this.#publish(sink, group);
        if (version === undefined) continue;
        this.#db.complete(group, version);
        this.#stats.commits++;
        this.#stats.committedRows += group.rows.length;
        for (const item of group.entries) this.#settle(item, version);
      }
    } catch (error) {
      const reason = failure(error);
      for (const [id, waiter] of this.#waiters) {
        if (waiter.target === target) {
          waiter.reject(reason);
          this.#waiters.delete(id);
        }
      }
      throw reason;
    } finally {
      this.#workers.delete(target);
    }
  }
  async #flushAll() {
    const results = await Promise.allSettled([...this.#sinks.keys()].map((target) => this.#start(target)));
    for (const result of results) if (result.status === 'rejected') throw result.reason;
  }
  async flush(): Promise<void> {
    if (this.#closing) return this.#closing;
    await this.#flushAll();
  }
  async listen(options: ListenOptions): Promise<ZerobusServer> {
    if (this.#closing) throw new ZerobusError('CLOSED', 'This writer is closing.');
    const task = serve(this, options, () => this.#servers.delete(task));
    this.#servers.add(task);
    try {
      return await task;
    } catch (error) {
      this.#servers.delete(task);
      throw error;
    }
  }

  close(): Promise<void> {
    return (this.#closing ??= this.#shutdown());
  }
  async #shutdown() {
    try {
      const stops = await Promise.allSettled([
        this.#flushAll(),
        ...[...this.#servers].map(async (server) => (await server).close()),
      ]);
      for (const result of stops) if (result.status === 'rejected') throw result.reason;
    } finally {
      this.#db.close();
    }
  }
}
