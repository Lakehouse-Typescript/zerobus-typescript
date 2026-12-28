import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { copyFile, cp, readFile, readdir, rename, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { FileStorage, openTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Zerobus } from 'zerobus-typescript';
import { fixture, key, row, schema, temporary } from './helpers.mjs';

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
          published ? { sequence: '1', requests: 2, attemptedVersion: published } : null,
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

async function expireMarker(path) {
  const table = await (
    await openTable(path)
  ).setProperties({
    'delta.setTransactionRetentionDuration': 'interval 0 seconds',
  });
  return table.append([{ id: 42n, name: 'external' }]);
}

for (const state of ['confirmed', 'interrupted', 'legacy']) {
  test('Delta detects a fork that reuses the stream sequence (' + state + ')', async (t) => {
    const { root, path, options, open } = await fixture(t);
    await (await open()).close();
    const branch = join(root, 'branch');
    const checkpoint = join(root, 'branch.sqlite');
    await cp(path, branch, { recursive: true });
    await copyFile(options.checkpoint, checkpoint);
    if (state === 'interrupted') {
      const crash = run('./crash.mjs', 'committed', JSON.stringify(options));
      assert.equal(crash.status, 42, crash.stderr);
    } else {
      const writer = await open();
      await Promise.all([
        writer.ingest('orders', [row], key),
        writer.ingest('orders', [{ ...row, id: 2n }], { idempotencyKey: 'batch-2' }),
      ]);
      await writer.close();
    }
    if (state === 'legacy') {
      // Legacy receipts still identify the exact version of their transaction.
      const old = new DatabaseSync(options.checkpoint);
      old.exec('ALTER TABLE queue DROP COLUMN deltaHash');
      old.close();
      assert.equal((await unchanged(root, options)).targets[0].status, 'ready');
      await (await openTable(branch)).append([{ id: 5n, name: 'external' }]);
    }
    const fork = await open({ checkpoint, targets: { orders: { format: 'delta', path: branch } } });
    const other = [
      { id: 3n, name: 'branch' },
      { id: 4n, name: 'branch' },
    ];
    const receipt = await fork.ingest('orders', other, { idempotencyKey: 'other' });
    assert.equal(receipt.version, state === 'legacy' ? '2' : '1');
    await fork.close();
    const live = state === 'confirmed' ? await open() : undefined;
    await rename(path, path + '.original');
    await rename(branch, path);
    if (live) {
      await assert.rejects(live.getReceipt('orders', key.idempotencyKey), { code: 'TARGET_CHANGED' });
      await assert.rejects(live.ingest('orders', [row], key), { code: 'TARGET_CHANGED' });
      await live.close();
    }
    for (const expired of [false, true]) {
      if (expired) await expireMarker(path);
      const report = await unchanged(root, options);
      assert.equal(report.ok, false);
      assert.equal(report.targets[0].marker?.sequence ?? null, expired ? null : '1');
      assert.equal(report.targets[0].status, 'history-mismatch');
      assert.equal(report.targets[0].publishedVersion, null);
      await assert.rejects(Zerobus.open(options), { code: 'TARGET_CHANGED' });
    }
    await rename(path, branch);
    await rename(path + '.original', path);
    const restored = await open();
    assert.equal((await restored.getReceipt('orders', key.idempotencyKey)).version, '1');
    await restored.ingest('orders', other, { idempotencyKey: 'new' });
    await restored.close();
    assert.equal((await unchanged(root, options)).targets[0].status, 'ready');
  });
}

test('Delta requires the confirmed JSON commit even when a checkpoint retains its marker', async (t) => {
  const { root, path, options, open } = await fixture(t);
  const bus = await open();
  const receipt = await bus.ingest('orders', [row], key);
  await (await openTable(path)).checkpoint();
  const log = join(path, '_delta_log', receipt.version.padStart(20, '0') + '.json');
  await rename(log, join(root, 'confirmed.json'));
  await assert.rejects(bus.getReceipt('orders', key.idempotencyKey), { code: 'UNAVAILABLE' });
  await bus.close();
  const result = await unchanged(root, options);
  assert.equal(result.targets[0].marker.sequence, '1');
  assert.equal(result.targets[0].status, 'unavailable');
  await assert.rejects(Zerobus.open(options), { code: 'UNAVAILABLE' });
  await rename(join(root, 'confirmed.json'), log);
  await (await open()).close();
});

test('Delta bounds concurrent log reads and reports the earliest conflict first', async (t) => {
  const { root, path, options, open } = await fixture(t);
  const writer = await open();
  await writer.close();
  const checkpoint = join(root, 'earlier.sqlite');
  await copyFile(options.checkpoint, checkpoint);
  const next = await open();
  await next.ingest('orders', [row], key);
  await next.close();
  let table = await expireMarker(path);
  for (let i = 0; i < 9; i++) table = await table.append([{ id: BigInt(i), name: 'external' }]);
  await table.checkpoint();
  let active = 0,
    peak = 0,
    reads = 0;
  class Logs extends FileStorage {
    async read(key, ...args) {
      if (!key.endsWith('.json')) return super.read(key, ...args);
      reads++;
      peak = Math.max(peak, ++active);
      try {
        if (key.endsWith('02.json')) throw new Error('later failure');
        await new Promise((resolve) => setImmediate(resolve));
        return await super.read(key, ...args);
      } finally {
        active--;
      }
    }
  }
  const targets = { orders: { format: 'delta', storage: new Logs(path) } };
  const report = await unchanged(root, { ...options, checkpoint, targets });
  assert.equal(report.targets[0].status, 'checkpoint-behind');
  assert.ok(peak > 1 && peak <= 8);
  assert.ok(reads <= 8);
  assert.equal(active, 0);
});

for (const state of ['before first receipt', 'after a receipt', 'legacy binding']) {
  test('Delta rejects a stale backup ' + state + ' after transaction expiry', async (t) => {
    const { root, open, options, path, rows } = await fixture(t);
    const first = await open();
    if (state === 'after a receipt') await first.ingest('orders', [row], key);
    await first.close();
    const backup = { ...options, checkpoint: join(root, 'backup.sqlite') };
    await copyFile(options.checkpoint, backup.checkpoint);
    if (state === 'legacy binding') {
      const old = new DatabaseSync(backup.checkpoint);
      old.exec('DROP TABLE delta_starts');
      old.close();
      assert.equal((await unchanged(root, backup)).targets[0].status, 'ready');
    }

    const next = await open();
    const batch = [{ id: 2n, name: 'second' }];
    const id = { idempotencyKey: 'second' };
    const written = await next.ingest('orders', batch, id);
    await next.close();
    await expireMarker(path);
    const stale = await unchanged(root, backup);
    assert.equal(stale.ok, false);
    assert.equal(stale.targets[0].status, 'checkpoint-behind');
    assert.equal(stale.targets[0].marker, null);
    await assert.rejects(Zerobus.open(backup), { code: 'TARGET_CHANGED' });
    assert.equal((await unchanged(root, backup)).targets[0].status, 'checkpoint-behind');

    const current = await open();
    assert.deepEqual(await current.ingest('orders', batch, id), { ...written, duplicate: true });
    assert.deepEqual(
      (await rows()).filter((r) => r.id === 2n),
      batch,
    );
  });
}

test('Delta requires continuous log evidence after binding and skips earlier commits', async (t) => {
  const { root, open, path, options } = await fixture(t);
  const previous = await (await openTable(path)).append([row]);
  await (await open()).close();
  const intervening = await previous.append([{ id: 2n, name: 'other writer' }]);
  const latest = await expireMarker(path);
  await latest.checkpoint();
  const log = (version) => join(path, '_delta_log', String(version).padStart(20, '0') + '.json');
  await rename(log(previous.version), join(root, 'before-binding.json'));
  assert.equal((await unchanged(root, options)).targets[0].status, 'ready');
  await (await open()).close();
  await rename(log(intervening.version), join(root, 'after-binding.json'));
  const blocked = await unchanged(root, options);
  assert.equal(blocked.ok, false);
  assert.equal(blocked.targets[0].status, 'unavailable');
  await assert.rejects(Zerobus.open(options), { code: 'UNAVAILABLE' });
});

test('Delta matches the exact interrupted attempt and checks for later writes after expiry', async (t) => {
  const { root, open, options, path, rows } = await fixture(t);
  const crash = run('./crash.mjs', 'committed', JSON.stringify(options));
  assert.equal(crash.status, 42, crash.stderr);
  const published = String((await openTable(path)).version);
  const external = await (await openTable(path)).append([{ id: 3n, name: 'other' }]);
  const backup = { ...options, checkpoint: join(root, 'pending.sqlite') };
  const db = new DatabaseSync(options.checkpoint);
  db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
  db.close();
  await copyFile(options.checkpoint, backup.checkpoint);
  for (const expired of [false, true]) {
    if (expired) await expireMarker(path);
    for (const attempt of [null, String(external.version)]) {
      const wrong = new DatabaseSync(backup.checkpoint);
      wrong.prepare('UPDATE queue SET attempt=? WHERE id=groupId').run(attempt);
      wrong.close();
      const mismatch = await unchanged(root, backup);
      assert.equal(mismatch.targets[0].status, 'history-mismatch');
      assert.equal(mismatch.targets[0].publishedVersion, null);
      await assert.rejects(Zerobus.open(backup), { code: 'TARGET_CHANGED' });
    }
  }
  await copyFile(options.checkpoint, backup.checkpoint);
  const resumed = await open();
  assert.equal((await resumed.getReceipt('orders', key.idempotencyKey)).version, published);
  assert.equal((await rows()).length, 4);
  await resumed.ingest('orders', [{ id: 4n, name: 'later' }], { idempotencyKey: 'later' });
  await resumed.close();
  const stale = await unchanged(root, backup);
  assert.equal(stale.targets[0].marker, null);
  assert.equal(stale.targets[0].status, 'checkpoint-behind');
  assert.equal(stale.targets[0].publishedVersion, null);
  await assert.rejects(Zerobus.open(backup), { code: 'TARGET_CHANGED' });
});

test('Iceberg ties recovery to the original staged snapshot even when a fork reuses the sequence', async (t) => {
  const { root, path, options, open, rows } = await fixture(t, 'iceberg');
  await (await open()).close();
  const checkpoint = join(root, 'other.sqlite');
  await copyFile(options.checkpoint, checkpoint);
  await cp(path, path + '.empty', { recursive: true });
  const crash = run('./crash.mjs', 'committed', JSON.stringify(options));
  assert.equal(crash.status, 42, crash.stderr);
  const original = (await unchanged(root, options)).targets[0].publishedVersion;
  const properties = (await LocalTable.open(path)).properties();
  const stream = Object.keys(properties).find((key) => key.startsWith('zerobus.'));
  await rename(path, path + '.original');
  await cp(path + '.empty', path, { recursive: true });
  const other = await open({ checkpoint });
  const batch = [
    { id: 5n, name: 'a' },
    { id: 6n, name: 'b' },
  ];
  const fork = await other.ingest('orders', batch, { idempotencyKey: 'different' });
  await other.close();
  const [report] = (await unchanged(root, options)).targets;
  assert.equal(report.status, 'history-mismatch');
  assert.equal(report.pending.group.attemptedVersion, original);
  assert.equal(report.marker.version, fork.version);
  assert.notEqual(report.marker.version, original);
  assert.equal(report.publishedVersion, null);
  await assert.rejects(Zerobus.open(options), { code: 'TARGET_CHANGED' });
  assert.deepEqual(await rows(), batch);
  await rename(path, path + '.different');
  // A copied property cannot override a retained, unrelated snapshot at the same position.
  await rename(path + '.empty', path);
  const external = await (await LocalTable.open(path)).append(batch);
  await external.updateProperties({ [stream]: properties[stream] });
  const [copied] = (await unchanged(root, options)).targets;
  assert.equal(copied.marker.version, original);
  assert.equal(copied.status, 'history-mismatch');
  await assert.rejects(Zerobus.open(options), { code: 'TARGET_CHANGED' });
  await rename(path, path + '.external');
  await rename(path + '.original', path);
  const resumed = await open();
  assert.equal((await resumed.getReceipt('orders', 'batch-2')).version, original);
  assert.equal((await rows()).length, 2);
});

for (const formatVersion of [1, 3]) {
  test(
    'Iceberg v' +
      formatVersion +
      ' blocks duplicate publication after a missing marker and snapshot expiration',
    async (t) => {
      const root = await temporary(t);
      const path = join(root, 'orders');
      const options = {
        checkpoint: join(root, 'queue.sqlite'),
        targets: { orders: { format: 'iceberg', path } },
      };
      await LocalTable.create(path, schema, { formatVersion });
      const rows = async () => Array.fromAsync((await LocalTable.open(path)).scan());
      const crash = run('./crash.mjs', 'committed', JSON.stringify(options));
      assert.equal(crash.status, 42, crash.stderr);
      let table = await LocalTable.open(path);
      const stream = Object.keys(table.properties()).find((k) => k.startsWith('zerobus.'));
      const saved = table.properties()[stream];
      table = await table.updateProperties({}, [stream]);
      table = await table.append([{ id: 3n, name: 'external' }]);
      for (const expired of [false, true]) {
        if (expired) {
          const cutoff = Date.now() + 1000;
          table = await table.expireSnapshots({ olderThan: cutoff, now: cutoff, retainLast: 1 });
          assert.equal(table.metadata.snapshots.length, 1);
        }
        const [report] = (await unchanged(root, options)).targets;
        assert.equal(report.marker, null);
        assert.equal(report.status, 'history-mismatch');
        assert.match(report.action, /Iceberg/);
        await assert.rejects(Zerobus.open(options), { code: 'TARGET_CHANGED' });
        assert.equal((await rows()).length, 3);
      }
      await table.updateProperties({ [stream]: saved });
      const resumed = await Zerobus.open(options);
      t.after(() => resumed.close());
      assert.equal((await resumed.getReceipt('orders', 'batch-2')).version, saved.split(':')[1]);
      assert.equal((await rows()).length, 3);
    },
  );
}

test('legacy Iceberg checkpoints resume confirmed and queued requests and flag ambiguous publications', async (t) => {
  for (const state of ['confirmed', 'queued', 'committed']) {
    const { root, open, options, rows, path } = await fixture(t, 'iceberg');
    if (state === 'confirmed') {
      const bus = await open();
      await bus.ingest('orders', [row], key);
      await bus.close();
    } else {
      const crash = run('./crash.mjs', state, JSON.stringify(options));
      assert.equal(crash.status, 42, crash.stderr);
    }
    const legacy = new DatabaseSync(options.checkpoint);
    legacy.exec('ALTER TABLE queue DROP COLUMN icebergSequence; UPDATE queue SET attempt=NULL');
    legacy.close();
    const [report] = (await unchanged(root, options)).targets;
    if (state === 'committed') {
      assert.equal(report.status, 'history-mismatch');
      assert.match(report.action, /original Iceberg snapshot/);
      await assert.rejects(Zerobus.open(options), { code: 'TARGET_CHANGED' });
      assert.equal((await unchanged(root, options)).targets[0].status, 'history-mismatch');
      assert.equal((await rows()).length, 2);
      let table = await LocalTable.open(path);
      const stream = Object.keys(table.properties()).find((key) => key.startsWith('zerobus.'));
      table = await table.updateProperties({}, [stream]);
      table = await table.append([{ id: 3n, name: 'external' }]);
      const cutoff = Date.now() + 1000;
      await table.expireSnapshots({ olderThan: cutoff, now: cutoff, retainLast: 1 });
      await assert.rejects(Zerobus.open(options), { code: 'TARGET_CHANGED' });
      assert.equal((await rows()).length, 3);
    } else {
      assert.equal(report.status, state === 'confirmed' ? 'ready' : 'queued');
      const resumed = await open();
      assert.equal((await resumed.ingest('orders', [row], key)).duplicate, true);
      assert.equal((await rows()).length, state === 'confirmed' ? 1 : 2);
    }
  }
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
