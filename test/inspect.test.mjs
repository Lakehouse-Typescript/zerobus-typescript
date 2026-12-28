import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { copyFile, cp, readFile, readdir, rename, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { FileStorage, openTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Zerobus } from 'zerobus-typescript';
import { fixture, key, row } from './helpers.mjs';

const script = (name) => fileURLToPath(new URL(name, import.meta.url));
function run(name, ...args) {
  const { ZEROBUS_TOKEN: _, ...env } = process.env;
  return spawnSync(process.execPath, [script(name), ...args], { encoding: 'utf8', timeout: 180000, env });
}
async function contents(path) {
  const files = {};
  for (const item of await readdir(path, { withFileTypes: true })) {
    const full = join(path, item.name);
    files[item.name] = item.isDirectory() ? await contents(full) : await readFile(full);
  }
  return files;
}
async function unchanged(root, options) {
  const before = await contents(root);
  const report = await Zerobus.inspect(options);
  assert.deepEqual(await contents(root), before);
  assert.doesNotMatch(
    JSON.stringify(report),
    /batch-1|batch-2|München|zerobus\.|9007199254740993|idempotencyKey|payload|requestKey/,
  );
  return report;
}

for (const format of ['delta', 'iceberg']) {
  for (const phase of ['queued', 'committed']) {
    test(
      format + ' diagnoses a ' + phase + ' group after abrupt exit without changing any files',
      async (t) => {
        const { root, options, path, open, rows } = await fixture(t, format);
        const crash = run('./crash.mjs', phase, JSON.stringify(options));
        assert.equal(crash.status, 42, crash.stderr);
        let published = null;
        if (phase === 'committed') {
          const table = format === 'delta' ? await openTable(path) : await LocalTable.open(path);
          published = String(format === 'delta' ? table.version : table.currentSnapshot()['snapshot-id']);
          await table.append([{ id: 42n, name: 'external' }]);
        }
        const report = await unchanged(root, options);
        assert.equal(report.ok, true);
        const [entry] = report.targets;
        assert.equal(entry.target, 'orders');
        assert.equal(entry.status, published ? 'published' : 'queued');
        assert.equal(entry.confirmed, null);
        assert.equal(entry.pending.requests, 2);
        assert.equal(entry.pending.rows, 2);
        assert.ok(entry.pending.bytes > 0);
        assert.equal(entry.publishedVersion, published);
        assert.deepEqual(
          entry.marker,
          published ? { sequence: '1', version: format === 'delta' ? null : published } : null,
        );
        assert.deepEqual(
          entry.pending.group,
          published
            ? { sequence: '1', requests: 2, attemptedVersion: format === 'delta' ? published : null }
            : null,
        );
        if (published) assert.notEqual(entry.tableVersion, published);
        assert.deepEqual(await unchanged(root, options), report);
        if (!published) {
          const missing = await unchanged(root, { ...options, targets: { newName: options.targets.orders } });
          assert.equal(missing.ok, false);
          assert.deepEqual(
            missing.targets.map((t) => t.status),
            ['unbound', 'missing-target'],
          );
        }
        const bus = await open({ maxBatchRows: 1 });
        const receipt = await bus.getReceipt('orders', key.idempotencyKey);
        assert.equal((await rows()).length, published ? 3 : 2);
        if (published) assert.equal(receipt.version, published);
      },
    );
  }

  test(format + ' distinguishes an older checkpoint, an older table and a different table', async (t) => {
    const { root, path, options, open } = await fixture(t, format);
    const first = await open();
    await assert.rejects(Zerobus.inspect(options), { code: 'CHECKPOINT_BUSY' });
    const [receipt, neighbor] = await Promise.all([
      first.ingest('orders', [row], key),
      first.ingest('orders', [{ ...row, id: 2n }], { idempotencyKey: 'neighbor' }),
    ]);
    assert.equal(receipt.version, neighbor.version);
    await first.close();
    const checked = await unchanged(root, options);
    assert.equal(checked.ok, true);
    assert.equal(checked.targets[0].status, 'ready');
    assert.deepEqual(checked.targets[0].confirmed, { sequence: '1', version: receipt.version });
    const checkpoint = join(root, 'backup #1?.sqlite');
    await copyFile(options.checkpoint, checkpoint);
    await cp(path, path + '.old', { recursive: true });
    const second = await open();
    const latest = await second.ingest('orders', [{ ...row, id: 3n }], { idempotencyKey: 'third' });
    await second.close();
    const older = await unchanged(root, { ...options, checkpoint });
    assert.equal(older.ok, false);
    assert.equal(older.targets[0].status, 'checkpoint-behind');
    assert.equal(older.targets[0].marker.sequence, '3');
    assert.deepEqual(older.targets[0].confirmed, checked.targets[0].confirmed);
    await rename(path, path + '.current');
    await rename(path + '.old', path);
    const rollback = await unchanged(root, options);
    assert.equal(rollback.ok, false);
    assert.equal(rollback.targets[0].status, 'table-behind');
    assert.deepEqual(rollback.targets[0].confirmed, { sequence: '3', version: latest.version });
    assert.equal(rollback.targets[0].marker.sequence, '1');
    const replacement = await fixture(t, format);
    const changed = await unchanged(root, { ...options, targets: replacement.options.targets });
    assert.equal(changed.targets[0].status, 'target-changed');
    assert.equal(changed.ok, false);
  });
}

test('inspection distinguishes Delta transaction expiry from lost history and detects a published group from the log', async (t) => {
  const { root, open, options, path } = await fixture(t);
  const bus = await open();
  const receipt = await bus.ingest('orders', [row], key);
  await bus.close();
  const table = await (
    await openTable(path)
  ).setProperties({ 'delta.setTransactionRetentionDuration': 'interval 0 seconds' });
  await table.overwrite([]);
  const report = await unchanged(root, options);
  assert.equal(report.targets[0].status, 'ready');
  assert.equal(report.targets[0].marker, null);
  assert.equal(report.targets[0].confirmed.version, receipt.version);
  class MissingHistory extends FileStorage {
    async read(key, ...args) {
      if (key === '_delta_log/' + receipt.version.padStart(20, '0') + '.json')
        throw new Error('private-storage-detail');
      return super.read(key, ...args);
    }
  }
  const blocked = await unchanged(root, {
    ...options,
    targets: { orders: { format: 'delta', storage: new MissingHistory(path) } },
  });
  assert.equal(blocked.targets[0].status, 'unavailable');
  assert.equal(blocked.ok, false);
  assert.doesNotMatch(JSON.stringify(blocked), /private-storage-detail/);

  const another = await fixture(t);
  const crash = run('./crash.mjs', 'committed', JSON.stringify(another.options));
  assert.equal(crash.status, 42, crash.stderr);
  const written = await openTable(another.path);
  await (
    await written.setProperties({ 'delta.setTransactionRetentionDuration': 'interval 0 seconds' })
  ).overwrite([]);
  const detected = await unchanged(another.root, another.options);
  assert.equal(detected.targets[0].status, 'published');
  assert.equal(detected.targets[0].marker, null);
  assert.equal(detected.targets[0].publishedVersion, String(written.version));
});

test('inspection reports a changed Iceberg history alongside healthy targets and sanitizes server errors', async (t) => {
  const ice = await fixture(t, 'iceberg');
  const delta = await fixture(t);
  const options = {
    ...ice.options,
    targets: { ...ice.options.targets, archive: delta.options.targets.orders },
  };
  const bus = await ice.open(options);
  await bus.ingest('orders', [row], key);
  await bus.close();
  const table = await LocalTable.open(ice.path);
  const stream = Object.keys(table.properties()).find((name) => name.startsWith('zerobus.'));
  const [sequence, snapshot] = table.properties()[stream].split(':');
  const changed = await table.updateProperties({ [stream]: sequence + ':' + String(BigInt(snapshot) + 1n) });
  const inaccessible = {
    format: 'iceberg',
    catalog: {
      openTable() {
        throw new Error('private-catalog-detail');
      },
    },
    table: { namespace: ['ns'], name: 'offline' },
  };
  const result = await unchanged(ice.root, {
    ...options,
    targets: { ...options.targets, unreachable: inaccessible },
  });
  assert.equal(result.ok, false);
  assert.deepEqual(
    result.targets.map((t) => t.status),
    ['history-mismatch', 'ready', 'unavailable'],
  );
  assert.doesNotMatch(JSON.stringify(result), /private-catalog-detail/);
  await changed.updateProperties({ [stream]: 'malformed-private-value' });
  const malformed = await unchanged(ice.root, options);
  assert.equal(malformed.targets[0].status, 'history-mismatch');
  assert.doesNotMatch(JSON.stringify(malformed), /malformed-private-value/);
});

test('inspect CLI uses config-relative paths, works offline and distinguishes blockers from command errors', async (t) => {
  const { root, open, options } = await fixture(t);
  const config = join(root, 'config.json');
  const cli = () => run('../dist/cli.js', 'inspect', '--config', config);
  const write = (checkpoint, path = 'delta') =>
    writeFile(config, JSON.stringify({ checkpoint, targets: { orders: { format: 'delta', path } } }));
  await write('missing/queue.sqlite');
  const before = await contents(root);
  const missing = cli();
  assert.equal(missing.status, 1);
  assert.deepEqual(await contents(root), before);
  const bus = await open();
  await bus.ingest('orders', [row], key);
  await write('queue.sqlite');
  const busy = cli();
  assert.equal(busy.status, 1);
  assert.match(busy.stderr, /Stop the checkpoint writer/);
  await bus.close();
  const ready = cli();
  assert.equal(ready.status, 0, ready.stderr);
  assert.deepEqual(JSON.parse(ready.stdout), await unchanged(root, options));
  await writeFile(
    config,
    JSON.stringify({
      checkpoint: 'queue.sqlite',
      targets: {
        orders: { format: 'delta', path: 'delta' },
        missing: { format: 'delta', path: 'missing-table' },
        offline: {
          format: 'iceberg',
          catalogUrl: 'private-invalid-catalog',
          table: { namespace: ['ns'], name: 'orders' },
        },
      },
    }),
  );
  const saved = await contents(root);
  const unavailable = cli();
  assert.equal(unavailable.status, 2, unavailable.stderr);
  assert.deepEqual(
    JSON.parse(unavailable.stdout).targets.map((t) => t.status),
    ['ready', 'unavailable', 'unavailable'],
  );
  assert.doesNotMatch(unavailable.stdout + unavailable.stderr, /private-invalid-catalog/);
  assert.deepEqual(await contents(root), saved);
});
