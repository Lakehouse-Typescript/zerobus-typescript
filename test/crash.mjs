import { DatabaseSync } from 'node:sqlite';
import { Zerobus } from 'zerobus-typescript';
import { row, key } from './helpers.mjs';

const [phase, json] = process.argv.slice(2);
const bus = await Zerobus.open(JSON.parse(json));
const prepare = DatabaseSync.prototype.prepare;
DatabaseSync.prototype.prepare = function (sql, ...args) {
  if ((phase === 'committed' || phase === 'split') && sql.startsWith('UPDATE queue SET version='))
    process.exit(42);
  return prepare.call(this, sql, ...args);
};
const first = bus.ingest('orders', [row], key);
const second = bus.ingest('orders', [{ ...row, id: 2n }], { idempotencyKey: 'batch-2' });
if (phase === 'split') {
  const later = [3, 4, 5, 6, 7, 8].map((id) => {
    const rows = [{ ...row, id: BigInt(id) }];
    if (id === 6) rows.push({ id: 60n });
    return bus.ingest('orders', rows, { idempotencyKey: 'batch-' + id });
  });
  await Promise.allSettled([first, second, ...later]);
}
if (phase === 'queued') process.exit(42);
await Promise.all([first, second]);
throw new Error('Expected the worker to exit before acknowledging.');
