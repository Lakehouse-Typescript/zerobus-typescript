import { createHash } from 'node:crypto';
import { invalid } from './errors.js';

export type Row = Record<string, unknown>;
export interface IngestOptions {
  readonly idempotencyKey: string;
}
export interface Receipt extends IngestOptions {
  readonly target: string;
  readonly rowCount: number;
  /** Decimal Iceberg snapshot ID or Delta version. */
  readonly version: string;
  readonly duplicate: boolean;
}

export function checkTarget(target: string) {
  if (typeof target !== 'string' || !/^[a-zA-Z0-9_][a-zA-Z0-9._-]{0,127}$/.test(target))
    invalid('Use a target name of up to 128 letters, digits, underscores, dots or hyphens.');
}
export function checkKey(key: string) {
  if (typeof key !== 'string' || !/^[\x21-\x7e]{1,256}$/.test(key))
    invalid('Supply an Idempotency-Key of 1 to 256 printable ASCII characters without spaces.');
}

function plain(value: unknown): value is Row {
  return (
    value !== null &&
    typeof value === 'object' &&
    [Object.prototype, null].includes(Object.getPrototypeOf(value))
  );
}

// Sorting record fields makes a retried request insensitive to JSON object key order.
function encode(value: unknown, depth: number): unknown {
  if (depth > 64) invalid('Rows may nest up to 64 levels.');
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') {
    if (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value)))
      invalid('Use a finite number or an exact bigint.');
    if (Object.is(value, -0)) return { $zerobus: ['negativeZero'] };
    return value;
  }
  if (typeof value === 'bigint') {
    const text = value.toString();
    if (text.replace('-', '').length > 128) invalid('Bigint values accept up to 128 digits.');
    return { $zerobus: ['bigint', text] };
  }
  if (value instanceof Date && Number.isFinite(value.getTime()))
    return { $zerobus: ['date', value.toISOString()] };
  if (value instanceof Uint8Array) return { $zerobus: ['binary', Buffer.from(value).toString('base64')] };
  if (Array.isArray(value)) return Array.from(value, (v) => encode(v, depth + 1));
  if (plain(value)) {
    if (Object.hasOwn(value, '$zerobus') || Object.getOwnPropertySymbols(value).length)
      invalid('Use string fields and reserve $zerobus for transport values.');
    return Object.fromEntries(
      Object.keys(value)
        .sort()
        .map((key) => [key, encode(value[key], depth + 1)]),
    );
  }
  invalid('Use JSON values, bigint, Date or Uint8Array for row fields.');
}
export function encodeRows(rows: readonly object[]): string {
  if (!Array.isArray(rows) || !rows.length) invalid('Supply a non-empty rows array.');
  return JSON.stringify(
    Array.from(rows, (row) => {
      if (!plain(row)) invalid('Each row must be a record.');
      return encode(row, 0);
    }),
  );
}

function revive(_: string, value: unknown) {
  if (!plain(value) || !Object.hasOwn(value, '$zerobus')) return value;
  const tag = value.$zerobus;
  if (Object.keys(value).length !== 1 || !Array.isArray(tag)) invalid('Invalid typed value.');
  if (tag.length === 1 && tag[0] === 'negativeZero') return -0;
  if (tag.length !== 2 || typeof tag[1] !== 'string') invalid('Expected a typed string value.');
  const text = tag[1];
  switch (tag[0]) {
    case 'bigint':
      if (/^-?\d{1,128}$/.test(text)) return BigInt(text);
      break;
    case 'date': {
      const d = new Date(text);
      if (Number.isFinite(d.getTime()) && d.toISOString() === text) return d;
      break;
    }
    case 'binary': {
      const data = Buffer.from(text, 'base64');
      if (data.toString('base64') === text) return data;
      break;
    }
  }
  invalid('Invalid typed value.');
}
export function parseJson(raw: string | Uint8Array): unknown {
  try {
    const body = typeof raw === 'string' ? raw : new TextDecoder('utf-8', { fatal: true }).decode(raw);
    return JSON.parse(body, revive);
  } catch {
    invalid('Expected UTF-8 JSON and valid typed fields.');
  }
}
export function decodeRows(raw: string | Uint8Array): Row[] {
  const rows = parseJson(raw);
  if (!Array.isArray(rows) || !rows.length || !rows.every(plain)) invalid('Expected an array of records.');
  return rows;
}
export function digest(body: string): string {
  return createHash('sha256').update(body).digest('hex');
}
