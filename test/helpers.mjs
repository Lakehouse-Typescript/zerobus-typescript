import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, openTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Zerobus } from 'zerobus-typescript';

export const schema = defineSchema([required('id', 'long'), required('name', 'string')]);
export const deltaSchema = s.struct({ id: s.long(), name: s.string() });
export const row = { id: 9007199254740993n, name: 'München' };
export const key = { idempotencyKey: 'batch-1' };
export async function temporary(t) {
  const root = await mkdtemp(join(tmpdir(), 'zerobus-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}
export async function fixture(t, format = 'delta', extra = {}) {
  const root = await temporary(t);
  const path = join(root, format);
  if (format === 'delta') await createTable(path, deltaSchema, { changeDataFeed: true });
  else await LocalTable.create(path, schema, { formatVersion: 3 });
  const options = { checkpoint: join(root, 'queue.sqlite'), targets: { orders: { format, path } }, ...extra };
  const open = async (additional = {}) => {
    const bus = await Zerobus.open({ ...options, ...additional });
    t.after(() => bus.close());
    return bus;
  };
  const rows = async () =>
    format === 'delta'
      ? (await openTable(path)).read()
      : Array.fromAsync((await LocalTable.open(path)).scan());
  return { root, path, open, options, rows };
}
