import { DatabaseSync } from 'node:sqlite';
import { Zerobus } from 'zerobus-typescript';
import { row, key } from './helpers.mjs';

const [phase, json] = process.argv.slice(2);
const bus = await Zerobus.open(JSON.parse(json));
const prepare = DatabaseSync.prototype.prepare;
DatabaseSync.prototype.prepare = function (sql, ...args) {
  if (phase === 'committed' && sql.startsWith('UPDATE queue SET version=')) process.exit(42);
  return prepare.call(this, sql, ...args);
};
const first = bus.ingest('orders', [row], key);
const second = bus.ingest('orders', [{ ...row, id: 2n }], { idempotencyKey: 'batch-2' });
if (phase === 'queued') process.exit(42);
await Promise.all([first, second]);
throw new Error('Expected the worker to exit before acknowledging.');
