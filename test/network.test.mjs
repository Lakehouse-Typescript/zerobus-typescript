import test from 'node:test';
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { ZerobusClient, ZerobusGrpcClient } from 'zerobus-typescript';
import { fixture, row, key } from './helpers.mjs';

const token = 'integration-test';
const headers = {
  authorization: 'Bearer ' + token,
  'content-type': 'application/json',
  'idempotency-key': 'request-1',
};
const rpcClient = (t, options) => {
  const client = new ZerobusGrpcClient({ retries: 0, ...options });
  t.after(() => client.close());
  return client;
};

test('HTTP retries a lost response, gRPC retrieves the receipt, stream sends new requests', async (t) => {
  const { open, rows } = await fixture(t, 'iceberg');
  const bus = await open();
  const server = await bus.listen({ token, port: 0, grpcPort: 0 });
  const { url, grpcAddress: address } = server;
  let calls = 0;
  const client = new ZerobusClient({
    url,
    token,
    async fetch(...args) {
      const result = await fetch(...args);
      if (calls++ === 0) {
        await result.text();
        throw new Error('Lost acknowledgement');
      }
      return result;
    },
  });
  const receipt = await client.ingest('orders', [row], key);
  assert.equal(calls, 2);
  assert.equal(receipt.duplicate, true);
  const grpc = rpcClient(t, { address, token });
  assert.deepEqual(await grpc.ingest('orders', [row], key), receipt);
  await assert.rejects(grpc.ingest('orders', [{ ...row, id: 8 }], key), { code: 'KEY_CONFLICT' });
  const stream = grpc.stream(
    [1n, 2n, 3n].map((id) => ({ idempotencyKey: 'r-' + id, target: 'orders', rows: [{ id, name: 'ok' }] })),
  );
  const receipts = await Array.fromAsync(stream);
  assert.deepEqual(
    receipts.map((r) => r.idempotencyKey),
    ['r-1', 'r-2', 'r-3'],
  );
  assert.equal(new Set(receipts.map((r) => r.version)).size, 3);
  assert.deepEqual((await rows()).map((r) => r.id).sort(), [1n, 2n, 3n, row.id]);
  const response = await fetch(url + '/v1/ingest/orders', {
    headers: { ...headers, 'idempotency-key': key.idempotencyKey },
  });
  assert.deepEqual(await response.json(), receipt);
  const stats = await fetch(url + '/v1/stats', { headers });
  assert.equal((await stats.json()).committedRows, 4);
  await server.close();
  await server.close();
});

test('both protocols authenticate and validate before writing', async (t) => {
  const { open, rows } = await fixture(t, 'delta', { maxBatchBytes: 300, maxBatchRows: 2 });
  const bus = await open();
  await assert.rejects(bus.listen({ token: '' }), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(bus.listen({ token, host: '0.0.0.0' }), { code: 'INVALID_ARGUMENT' });
  const { url, grpcAddress: address } = await bus.listen({ token, grpcPort: 0 });
  const post = (body, overrides = {}) =>
    fetch(url + '/v1/ingest/orders', { method: 'POST', headers: { ...headers, ...overrides }, body });
  assert.equal((await post('{}', { authorization: 'Bearer wrong' })).status, 401);
  assert.equal((await fetch(url + '/v1/stats')).status, 401);
  assert.equal((await post('{}')).status, 400);
  assert.equal((await post('hello')).status, 400);
  assert.equal((await post('x'.repeat(3000))).status, 413);
  assert.equal((await post('{"rows":[{"id":1,"name":2}]}')).status, 400);
  const unauthorized = rpcClient(t, { address, token: 'wrong' });
  await assert.rejects(unauthorized.ingest('orders', [row], key), { code: 'UNAUTHENTICATED' });
  await assert.rejects(Array.fromAsync(unauthorized.stream([{ target: 'orders', rows: [row], ...key }])), {
    code: 'UNAUTHENTICATED',
  });
  const grpc = rpcClient(t, { address, token });
  await assert.rejects(grpc.ingest('other', [row], key), { code: 'UNKNOWN_TARGET' });
  await assert.rejects(grpc.ingest('orders', [row, row, row], key), { code: 'TOO_LARGE' });
  await assert.rejects(Array.fromAsync(grpc.stream([{ target: 'orders', rows: [{}], ...key }])), {
    code: 'INVALID_ARGUMENT',
  });
  const client = new ZerobusClient({ url, token, retries: 0 });
  await assert.rejects(client.ingest('orders', [{ id: 1 }], key), { code: 'INVALID_ARGUMENT' });
  assert.deepEqual(await rows(), []);
  const ndjson = '{"id":"9007199254740993","name":"München"}\n{"id":4,"name":"ok"}\n';
  assert.equal((await post(ndjson, { 'content-type': 'application/x-ndjson' })).status, 200);
  assert.equal((await post('{"rows":[{"id":3,"name":"other"}]}')).status, 409);
  assert.deepEqual(await rows(), [row, { id: 4n, name: 'ok' }]);
});

test('CLI serves a configured table, writes over HTTP and reads stats', { timeout: 180000 }, async (t) => {
  const { root, rows } = await fixture(t);
  const config = join(root, 'config.json');
  const file = join(root, 'input.ndjson');
  await writeFile(
    config,
    JSON.stringify({ checkpoint: 'service.sqlite', targets: { orders: { format: 'delta', path: 'delta' } } }),
  );
  await writeFile(file, '{"id":"9007199254740993","name":"München"}\n');
  const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
  const env = { ...process.env, ZEROBUS_TOKEN: token };
  const worker = spawn(
    process.execPath,
    [cli, 'serve', '--config', config, '--port', '0', '--grpc-port', '0'],
    { env },
  );
  t.after(() => {
    if (worker.exitCode === null) worker.kill('SIGKILL');
  });
  const lines = createInterface({ input: worker.stdout });
  const response = await lines[Symbol.asyncIterator]().next();
  assert.ok(!response.done, 'Service should print bound endpoints');
  const { url, grpcAddress } = JSON.parse(response.value);
  const invoke = async (...args) =>
    JSON.parse((await promisify(execFile)(process.execPath, [cli, ...args], { env })).stdout);
  const args = ['--target', 'orders', '--key', 'cli', '--file', file, '--ndjson'];
  assert.equal((await invoke('ingest', '--url', url, ...args)).duplicate, false);
  assert.equal((await invoke('ingest', '--grpc', grpcAddress, ...args)).duplicate, true);
  assert.equal((await invoke('stats', '--url', url)).committedRows, 1);
  const exit = once(worker, 'exit');
  worker.kill('SIGTERM');
  assert.deepEqual(await exit, [0, null]);
  assert.deepEqual(await rows(), [row]);
});

test('a shared listener limit protects the writer and shutdown flushes a waiting response', async (t) => {
  const { open, rows } = await fixture(t, 'delta', { lingerMs: 60000 });
  const bus = await open();
  const { url, grpcAddress } = await bus.listen({ token, grpcPort: 0, maxInFlight: 1 });
  const http = new ZerobusClient({ url, token, retries: 0, timeoutMs: 90000 });
  const grpc = rpcClient(t, { address: grpcAddress, token });
  const first = http.ingest('orders', [row], key);
  const started = Date.now();
  while (bus.stats().pendingRequests === 0 && Date.now() - started < 30000)
    await new Promise((r) => setTimeout(r, 10));
  assert.equal(bus.stats().pendingRequests, 1);
  await assert.rejects(grpc.ingest('orders', [row], { idempotencyKey: 'excess' }), { code: 'OVERLOADED' });
  const [receipt] = await Promise.all([first, bus.close()]);
  assert.equal(receipt.rowCount, 1);
  assert.deepEqual(await rows(), [row]);
});
