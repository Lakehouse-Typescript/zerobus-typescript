#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { readFileSync } from 'node:fs';
import { basename, dirname, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { buffer } from 'node:stream/consumers';
import type { TableIdentifier } from 'iceberg-typescript/rest';
import { invalid } from './errors.js';

const command = basename(process.argv[1] ?? 'zerobus').replace(/^cli\.js$/, 'zerobus');
const usage = [
  'Usage: ' + command + ' serve --config config.json [--port 8080] [--grpc-port 8081]',
  '       ' +
    command +
    ' ingest (--url URL | --grpc HOST:PORT) --target NAME --key KEY [--file PATH] [--ndjson]',
  '       ' + command + ' stats --url URL',
  '       ' + command + ' inspect --config config.json',
  '',
  'Set ZEROBUS_TOKEN for service authentication. Input defaults to a JSON array on stdin.',
  '  --host HOST          HTTP and gRPC host, default 127.0.0.1',
  '  --tls-cert PATH      Server certificate chain in PEM format',
  '  --tls-key PATH       Server private key in PEM format',
  '  --tls                Enable TLS for gRPC clients',
  '  --ca PATH            Trust this root certificate for gRPC',
  '  -h, --help           Show this help',
  '  --version            Print the installed version',
  '',
  'Example:',
  '  ' + command + ' stats --url http://127.0.0.1:8080',
].join('\n');

async function configuration(path: string, inspecting = false) {
  const config = JSON.parse(await readFile(path, 'utf8'));
  const root = dirname(resolve(path));
  if (
    !config ||
    typeof config.checkpoint !== 'string' ||
    !config.checkpoint.trim() ||
    !config.targets ||
    typeof config.targets !== 'object' ||
    Array.isArray(config.targets)
  )
    invalid('Supply checkpoint and targets in the configuration.');
  config.checkpoint = resolve(root, config.checkpoint);
  for (const target of Object.values(config.targets)) {
    if (!target || typeof target !== 'object') invalid('Expected a table configuration.');
    if ('path' in target && typeof target.path === 'string' && target.path.trim())
      target.path = resolve(root, target.path);
    else if ('catalogUrl' in target && typeof target.catalogUrl === 'string' && 'table' in target) {
      const { RestCatalog } = await import('iceberg-typescript/rest');
      const token = process.env.ICEBERG_BEARER_TOKEN;
      const url = target.catalogUrl;
      const connect = () =>
        RestCatalog.connect(url, {
          ...(token && { token }),
          allowLocalFileIO: 'allowLocalFileIO' in target && target.allowLocalFileIO === true,
        });
      // A catalog outage affects one inspection result. Keep all other targets visible.
      const catalog = inspecting
        ? {
            async openTable(table: TableIdentifier) {
              return (await connect()).openTable(table);
            },
          }
        : await connect();
      Object.assign(target, { catalog });
    } else invalid('Supply a table path or an Iceberg catalogUrl and table identifier.');
  }
  return config;
}

async function main() {
  const { values: v, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      version: { type: 'boolean' },
      config: { type: 'string' },
      host: { type: 'string' },
      port: { type: 'string' },
      'grpc-port': { type: 'string' },
      'tls-cert': { type: 'string' },
      'tls-key': { type: 'string' },
      url: { type: 'string' },
      grpc: { type: 'string' },
      target: { type: 'string' },
      key: { type: 'string' },
      file: { type: 'string' },
      tls: { type: 'boolean' },
      ca: { type: 'string' },
      ndjson: { type: 'boolean' },
    },
  });
  if (v.help) return console.log(usage);
  if (v.version)
    return console.log(
      command + ' ' + JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')).version,
    );
  const op = positionals[0];
  if (positionals.length !== 1 || !['serve', 'ingest', 'stats', 'inspect'].includes(op!))
    invalid('Choose serve, ingest, stats or inspect. See --help.');
  if (op === 'inspect') {
    if (!v.config) invalid('Supply --config.');
    const { Zerobus } = await import('./bus.js');
    const config = await configuration(v.config, true).catch(() =>
      invalid('Check the configuration file and catalog connection.'),
    );
    const report = await Zerobus.inspect(config);
    console.log(JSON.stringify(report));
    if (!report.ok) process.exitCode = 2;
    return;
  }
  const token = process.env.ZEROBUS_TOKEN;
  if (!token) invalid('Set ZEROBUS_TOKEN.');
  if (op === 'serve') {
    if (!v.config) invalid('Supply --config.');
    if (Boolean(v['tls-cert']) !== Boolean(v['tls-key']))
      invalid('Supply --tls-cert and --tls-key together.');
    const tls =
      v['tls-cert'] && v['tls-key']
        ? { cert: await readFile(v['tls-cert']), key: await readFile(v['tls-key']) }
        : undefined;
    const { Zerobus } = await import('./bus.js');
    const bus = await Zerobus.open(await configuration(v.config));
    try {
      const { url, grpcAddress } = await bus.listen({
        token,
        port: Number(v.port ?? 8080),
        ...(v.host && { host: v.host }),
        ...(tls && { tls }),
        ...(v['grpc-port'] !== undefined && { grpcPort: Number(v['grpc-port']) }),
      });
      console.log(JSON.stringify({ url, grpcAddress }));
      await new Promise<void>((done) => {
        const stop = () => {
          process.off('SIGTERM', stop);
          process.off('SIGINT', stop);
          done();
        };
        process.on('SIGTERM', stop);
        process.on('SIGINT', stop);
      });
    } finally {
      await bus.close();
    }
    return;
  }
  if (op === 'stats') {
    if (!v.url) invalid('Supply --url.');
    const result = await fetch(v.url.replace(/\/$/, '') + '/v1/stats', {
      headers: { authorization: 'Bearer ' + token },
      redirect: 'error',
      signal: AbortSignal.timeout(30000),
    });
    if (!result.ok) invalid('Stats request returned HTTP ' + result.status);
    return console.log(JSON.stringify(await result.json()));
  }
  if (!v.target || !v.key || Boolean(v.url) === Boolean(v.grpc))
    invalid('Supply --target, --key and one of --url or --grpc.');
  const { decodeRows, parseJson } = await import('./codec.js');
  const raw = v.file && v.file !== '-' ? await readFile(v.file) : await buffer(process.stdin);
  const rows = v.ndjson
    ? new TextDecoder('utf-8', { fatal: true })
        .decode(raw)
        .split('\n')
        .filter((line) => line.trim())
        .map((line) => parseJson(line) as object)
    : decodeRows(raw);
  const { ZerobusClient, ZerobusGrpcClient } = await import('./client.js');
  const client = v.grpc
    ? new ZerobusGrpcClient({
        address: v.grpc,
        token,
        ...(v.ca ? { tls: await readFile(v.ca) } : v.tls ? { tls: true as const } : {}),
      })
    : new ZerobusClient({ url: v.url!, token });
  try {
    console.log(JSON.stringify(await client.ingest(v.target, rows, { idempotencyKey: v.key })));
  } finally {
    if ('close' in client) client.close();
  }
}
main().catch((error) => {
  let message = error instanceof Error ? error.message : String(error);
  if (error instanceof TypeError && 'code' in error && String(error.code).startsWith('ERR_PARSE_ARGS_')) {
    message = `${message.split('. To specify a positional argument')[0]}\nRun ${command} --help for usage.`;
  }
  console.error(command + ':', message);
  process.exitCode = 1;
});
