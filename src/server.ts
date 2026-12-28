import { createServer as http, type IncomingMessage, type ServerResponse } from 'node:http';
import { createServer as https } from 'node:https';
import { isIP } from 'node:net';
import {
  Server,
  ServerCredentials,
  type ServerDuplexStream,
  type ServerUnaryCall,
  type sendUnaryData,
} from '@grpc/grpc-js';
import type { Zerobus } from './bus.js';
import { decodeRows, parseJson, type Receipt } from './codec.js';
import { bounded, failure, invalid, ZerobusError } from './errors.js';
import { authenticate, rpcFailure, service, tokenHeader, type WireBatch } from './transport.js';

export interface ListenOptions {
  readonly token: string;
  /** HTTP port. Zero chooses a free port. */
  readonly port?: number;
  /** Setting this option also opens a gRPC endpoint. */
  readonly grpcPort?: number;
  readonly host?: string;
  readonly tls?: { readonly key: Buffer; readonly cert: Buffer };
  readonly shutdownTimeoutMs?: number;
  /** Shared bound on unacknowledged HTTP and gRPC batches for this listener. */
  readonly maxInFlight?: number;
}
export interface ZerobusServer {
  readonly url: string;
  readonly grpcAddress?: string;
  close(): Promise<void>;
}
function reply(res: ServerResponse, code: number, body: unknown) {
  res.writeHead(code, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
  res.end(JSON.stringify(body));
}
async function body(req: IncomingMessage, max: number): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let total = 0;
  if (Number(req.headers['content-length']) > max)
    throw new ZerobusError('TOO_LARGE', 'Request body exceeds the configured limit.');
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    total += chunk.length;
    if (total > max) throw new ZerobusError('TOO_LARGE', 'Request body exceeds the configured limit.');
    chunks.push(chunk);
  }
  return Buffer.concat(chunks, total);
}

async function handle(bus: Zerobus, authorization: string, req: IncomingMessage, res: ServerResponse) {
  authenticate(authorization, req.headers.authorization);
  if (req.method === 'GET' && req.url === '/v1/stats') return reply(res, 200, bus.stats());
  const match = /^\/v1\/ingest\/([A-Za-z0-9._-]+)$/.exec(req.url ?? '');
  if (!match || !['POST', 'GET'].includes(req.method ?? ''))
    return reply(res, 404, { code: 'UNKNOWN_TARGET', message: 'Unknown route.' });
  const target = match[1]!;
  const key = req.headers['idempotency-key'];
  if (typeof key !== 'string') invalid('Supply Idempotency-Key.');
  if (req.method === 'GET') {
    const receipt = await bus.getReceipt(target, key);
    return receipt ? reply(res, 200, receipt) : reply(res, 404, { message: 'Receipt pending or unknown.' });
  }
  const type = req.headers['content-type']?.split(';')[0]?.trim().toLowerCase();
  if (type !== 'application/json' && type !== 'application/x-ndjson')
    invalid('Use application/json or application/x-ndjson.');
  const raw = await body(req, bus.maxBatchBytes + 1024);
  let rows: unknown;
  if (type === 'application/x-ndjson') {
    const text = new TextDecoder('utf8', { fatal: true });
    let data: string;
    try {
      data = text.decode(raw);
    } catch {
      invalid('Expected UTF-8 NDJSON.');
    }
    rows = data
      .split('\n')
      .filter((line) => line.trim())
      .map((line) => parseJson(line));
  } else {
    const value = parseJson(raw);
    if (!value || typeof value !== 'object' || !('rows' in value))
      invalid('Expected an object with a rows array.');
    rows = value.rows;
  }
  if (!Array.isArray(rows)) invalid('Expected a rows array.');
  const result = await bus.ingest(target, rows, { idempotencyKey: key });
  reply(res, 200, result);
}

function admission(limit: number) {
  let pending = 0;
  return async function accept<T>(work: () => Promise<T>): Promise<T> {
    if (pending >= limit)
      throw new ZerobusError('OVERLOADED', 'Too many concurrent requests. Retry with the same key.');
    pending++;
    try {
      return await work();
    } finally {
      pending--;
    }
  };
}

function grpcServer(bus: Zerobus, authorization: string, accept: ReturnType<typeof admission>) {
  const server = new Server({ 'grpc.max_receive_message_length': bus.maxBatchBytes + 1024 });
  async function append(message: WireBatch) {
    return accept(() =>
      bus.ingest(message.target, decodeRows(message.rowsJson), {
        idempotencyKey: message.idempotencyKey,
      }),
    );
  }
  server.addService(service, {
    Append(call: ServerUnaryCall<WireBatch, Receipt>, callback: sendUnaryData<Receipt>) {
      try {
        authenticate(authorization, call.metadata.get('authorization')[0]);
      } catch (error) {
        callback(rpcFailure(error));
        return;
      }
      void append(call.request).then(
        (receipt) => callback(null, receipt),
        (error) => callback(rpcFailure(error)),
      );
    },
    Stream(call: ServerDuplexStream<WireBatch, Receipt>) {
      try {
        authenticate(authorization, call.metadata.get('authorization')[0]);
      } catch (error) {
        call.emit('error', rpcFailure(error));
        return;
      }
      let busy = false,
        ended = false;
      call.on('data', (batch: WireBatch) => {
        call.pause();
        busy = true;
        void append(batch)
          .then((receipt) => {
            if (call.cancelled) return;
            call.write(receipt, () => {
              busy = false;
              if (ended) call.end();
              else call.resume();
            });
          })
          .catch((error) => call.emit('error', rpcFailure(error)));
      });
      call.on('end', () => {
        ended = true;
        if (!busy) call.end();
      });
    },
  });
  return server;
}

export async function serve(
  bus: Zerobus,
  options: ListenOptions,
  onClose: () => void,
): Promise<ZerobusServer> {
  const authorization = tokenHeader(options.token);
  const host = options.host ?? '127.0.0.1';
  const endpoint = isIP(host) === 6 ? '[' + host + ']' : host;
  const port = bounded(options.port ?? 0, 'port', 0, 65535);
  const grpcPort =
    options.grpcPort === undefined ? undefined : bounded(options.grpcPort, 'grpcPort', 0, 65535);
  const timeout = bounded(options.shutdownTimeoutMs ?? 5000, 'shutdownTimeoutMs');
  const { tls } = options;
  if (!tls && !['localhost', '::1', '127.0.0.1'].includes(host))
    invalid('Supply a TLS certificate and key to bind a remote interface.');
  const accept = admission(bounded(options.maxInFlight ?? 32, 'maxInFlight'));
  const listener = tls ? https(tls) : http();
  listener.requestTimeout = 30000;
  listener.on('request', (req: IncomingMessage, res: ServerResponse) => {
    void accept(() => handle(bus, authorization, req, res)).catch((error) => {
      const { status, code, message } = failure(error);
      if (!req.complete) res.setHeader('connection', 'close');
      if (status === 429 || status === 503) res.setHeader('retry-after', '1');
      if (status === 401) res.setHeader('www-authenticate', 'Bearer');
      reply(res, status, { code, message });
    });
  });
  let grpc: Server | undefined;
  let grpcAddress: string | undefined;
  try {
    await new Promise<void>((resolve, reject) => {
      listener.once('error', reject);
      listener.listen(port, host, () => {
        listener.off('error', reject);
        resolve();
      });
    });
    const address = listener.address();
    if (!address || typeof address === 'string') throw new Error('HTTP bind failed.');
    const url = (tls ? 'https://' : 'http://') + endpoint + ':' + address.port;
    if (grpcPort !== undefined) {
      const rpc = (grpc = grpcServer(bus, authorization, accept));
      const credentials = tls
        ? ServerCredentials.createSsl(null, [{ private_key: tls.key, cert_chain: tls.cert }])
        : ServerCredentials.createInsecure();
      const bound = await new Promise<number>((resolve, reject) =>
        rpc.bindAsync(endpoint + ':' + grpcPort, credentials, (err, p) => (err ? reject(err) : resolve(p))),
      );
      grpcAddress = endpoint + ':' + bound;
    }
    let closing: Promise<void> | undefined;
    async function close() {
      const timer = setTimeout(() => {
        listener.closeAllConnections();
        grpc?.forceShutdown();
      }, timeout);
      try {
        await Promise.all([
          new Promise<void>((resolve) => listener.close(() => resolve())),
          new Promise<void>((resolve) => (grpc ? grpc.tryShutdown(() => resolve()) : resolve())),
        ]);
      } finally {
        clearTimeout(timer);
        onClose();
      }
    }
    return { url, ...(grpcAddress && { grpcAddress }), close: () => (closing ??= close()) };
  } catch (error) {
    grpc?.forceShutdown();
    listener.close();
    throw error;
  }
}
