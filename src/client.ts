import { setTimeout as sleep } from 'node:timers/promises';
import { Client, credentials, Metadata, type ServiceError } from '@grpc/grpc-js';
import { checkKey, checkTarget, encodeRows, type IngestOptions, type Receipt } from './codec.js';
import { bounded, failure, invalid, ZerobusError } from './errors.js';
import { remoteFailure, service, serviceFailure, tokenHeader, type WireBatch } from './transport.js';

export interface ClientOptions {
  readonly token: string;
  readonly timeoutMs?: number;
  readonly retries?: number;
}
export interface HttpClientOptions extends ClientOptions {
  readonly url: string;
  readonly fetch?: typeof fetch;
}
export interface GrpcClientOptions extends ClientOptions {
  readonly address: string;
  /** Connect to a TLS endpoint using platform roots or the supplied root certificate. */
  readonly tls?: true | Buffer;
}
export interface StreamBatch<Name extends string = string> extends IngestOptions {
  readonly target: Name;
  readonly rows: readonly object[];
}

function checkReceipt<Name extends string>(
  value: unknown,
  target: Name,
  key: string,
  count: number,
): Receipt<Name> {
  const row = value as Receipt<Name> | undefined;
  if (
    row?.target !== target ||
    row.idempotencyKey !== key ||
    row.rowCount !== count ||
    typeof row.duplicate !== 'boolean' ||
    typeof row.version !== 'string' ||
    !/^\d+$/.test(row.version)
  ) {
    throw new ZerobusError('UNAVAILABLE', 'Unexpected receipt. Retry with the same key.');
  }
  return row;
}

abstract class Remote {
  protected readonly timeout: number;
  readonly #retries: number;
  readonly #token: string;
  constructor(options: ClientOptions) {
    this.timeout = bounded(options.timeoutMs ?? 30000, 'timeoutMs');
    this.#retries = bounded(options.retries ?? 2, 'retries', 0, 20);
    this.#token = tokenHeader(options.token);
  }
  protected authorization() {
    return this.#token;
  }
  protected abstract send(batch: WireBatch): Promise<unknown>;

  async ingest<Name extends string>(
    target: Name,
    rows: readonly object[],
    options: IngestOptions,
  ): Promise<Receipt<Name>> {
    const key = options?.idempotencyKey;
    checkKey(key);
    checkTarget(target);
    const batch = { target, idempotencyKey: key, rowsJson: Buffer.from(encodeRows(rows)) };
    const count = rows.length;
    for (let retry = 0; ; retry++) {
      try {
        return checkReceipt(await this.send(batch), target, key, count);
      } catch (error) {
        const e = failure(error);
        if (!e.retryable || retry >= this.#retries) throw e;
        await sleep(Math.min(2000, 100 * 2 ** retry));
      }
    }
  }
}

export class ZerobusClient extends Remote {
  readonly #url: string;
  readonly #fetch: typeof fetch;
  constructor(options: HttpClientOptions) {
    super(options);
    const url = new URL(options.url);
    if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash)
      invalid('Supply an HTTP(S) base URL.');
    this.#url = url.href.replace(/\/$/, '');
    this.#fetch = options.fetch ?? fetch;
  }
  protected async send(batch: WireBatch): Promise<unknown> {
    const result = await this.#fetch(this.#url + '/v1/ingest/' + batch.target, {
      method: 'POST',
      redirect: 'error',
      signal: AbortSignal.timeout(this.timeout),
      headers: {
        authorization: this.authorization(),
        'idempotency-key': batch.idempotencyKey,
        'content-type': 'application/json',
      },
      body: '{"rows":' + batch.rowsJson.toString() + '}',
    });
    const body = (await result.json()) as { code?: unknown; message?: unknown };
    if (!result.ok) throw remoteFailure(body?.code, body?.message);
    return body;
  }
}

export class ZerobusGrpcClient extends Remote {
  readonly #client: Client;
  constructor(options: GrpcClientOptions) {
    super(options);
    const tls = options.tls;
    this.#client = new Client(
      options.address,
      tls ? credentials.createSsl(tls === true ? undefined : tls) : credentials.createInsecure(),
    );
  }
  #metadata() {
    const metadata = new Metadata();
    metadata.set('authorization', this.authorization());
    return metadata;
  }
  protected send(batch: WireBatch): Promise<Receipt> {
    const method = service.Append!;
    return new Promise((resolve, reject) => {
      this.#client.makeUnaryRequest<WireBatch, Receipt>(
        method.path,
        method.requestSerialize,
        method.responseDeserialize,
        batch,
        this.#metadata(),
        { deadline: Date.now() + this.timeout },
        (error, value) => {
          if (error) reject(serviceFailure(error));
          else resolve(value!);
        },
      );
    });
  }

  /** Send one batch per acknowledgement over a single bidirectional RPC. */
  async *stream<Name extends string>(
    input: AsyncIterable<StreamBatch<Name>> | Iterable<StreamBatch<Name>>,
  ): AsyncGenerator<Receipt<Name>> {
    const method = service.Stream!;
    const call = this.#client.makeBidiStreamRequest<WireBatch, Receipt>(
      method.path,
      method.requestSerialize,
      method.responseDeserialize,
      this.#metadata(),
    );
    const replies = call[Symbol.asyncIterator]();
    // An upstream iterator can take time to provide the next item. Keep a
    // listener attached while idle so disconnects are reported to the caller.
    let disconnected: ServiceError | undefined;
    call.on('error', (e: ServiceError) => {
      disconnected = e;
    });
    const next = async () => {
      const timer = setTimeout(() => call.cancel(), this.timeout);
      try {
        return await replies.next();
      } catch (error) {
        throw disconnected ? serviceFailure(disconnected) : failure(error);
      } finally {
        clearTimeout(timer);
      }
    };
    let finished = false;
    try {
      for await (const { target, rows, idempotencyKey } of input) {
        if (disconnected) throw serviceFailure(disconnected);
        checkTarget(target);
        checkKey(idempotencyKey);
        const count = rows.length;
        call.write({ target, idempotencyKey, rowsJson: Buffer.from(encodeRows(rows)) });
        const reply = await next();
        if (reply.done)
          throw new ZerobusError('UNAVAILABLE', 'The stream ended before acknowledging the batch.');
        yield checkReceipt(reply.value, target, idempotencyKey, count);
      }
      if (disconnected) throw serviceFailure(disconnected);
      call.end();
      if (!(await next()).done) throw new ZerobusError('UNAVAILABLE', 'Unexpected trailing receipt.');
      finished = true;
    } finally {
      if (!finished) call.cancel();
    }
  }
  close() {
    this.#client.close();
  }
}
