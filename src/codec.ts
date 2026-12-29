import { createHash } from 'node:crypto';
import { invalid, ZerobusError } from './errors.js';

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

export function plain(value: unknown): value is Row {
  return (
    value !== null &&
    typeof value === 'object' &&
    [Object.prototype, null].includes(Object.getPrototypeOf(value))
  );
}

function checkNumber(value: number) {
  if (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value)))
    invalid('Use a finite number or an exact bigint.');
}

// Sorting record fields makes a retried request insensitive to JSON object key order.
function encode(value: unknown, depth: number): unknown {
  if (depth > 64) invalid('Rows may nest up to 64 levels.');
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') {
    checkNumber(value);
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
  if (value instanceof Uint8Array) {
    const bytes = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
    return { $zerobus: ['binary', bytes.toString('base64')] };
  }
  if (value instanceof Map) {
    const pairs = Array.from(value, ([key, item]) => [encode(key, depth + 1), encode(item, depth + 1)]);
    return { $zerobus: ['map', pairs] };
  }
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
  invalid('Use JSON values, bigint, Date, Uint8Array or Map for row fields.');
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

// Compare decimal values without expanding exponents. JSON.parse already checked the syntax.
function decimalForm(token: string): string {
  const [, sign, whole, fraction = '', exponent = '0'] = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(
    token,
  )!;
  const digits = whole! + fraction;
  const first = digits.search(/[1-9]/);
  if (first < 0) return '0';
  let end = digits.length;
  while (digits[end - 1] === '0') end--;
  const power = Number(exponent) - fraction.length + (digits.length - end);
  return sign + digits.slice(first, end) + 'e' + power;
}

function revive(_: string, value: unknown, context?: { source?: string }) {
  if (typeof value === 'number') {
    checkNumber(value);
    // Detect rounding before the parsed rows become a retry fingerprint.
    const source = context?.source;
    const encoded = String(value);
    if (!source || (source !== encoded && decimalForm(source) !== decimalForm(encoded)))
      invalid('Use a JSON number that preserves its decimal value, or send an exact string or bigint.');
    return value;
  }
  if (!plain(value) || !Object.hasOwn(value, '$zerobus')) return value;
  const tag = value.$zerobus;
  if (Object.keys(value).length !== 1 || !Array.isArray(tag)) invalid('Invalid typed value.');
  if (tag.length === 1 && tag[0] === 'negativeZero') return -0;
  if (tag.length === 2 && tag[0] === 'map' && Array.isArray(tag[1])) {
    const map = new Map<unknown, unknown>();
    for (const pair of tag[1]) {
      if (!Array.isArray(pair) || pair.length !== 2) invalid('Expected a map entry with a key and value.');
      // Map silently replaces duplicate keys and turns negative zero into positive zero.
      if (map.has(pair[0]) || Object.is(pair[0], -0)) invalid('Expected distinct, exact map keys.');
      map.set(pair[0], pair[1]);
    }
    return map;
  }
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
    // JSON.parse visits each distinct decoded field once, plus a synthetic root.
    // Each unquoted colon in valid JSON represents one original field. An excess
    // means a duplicate was overwritten, even if the names used different escapes.
    let fields = -1;
    const result = JSON.parse(body, function (key, value, context?: { source?: string }) {
      if (!Array.isArray(this)) fields++;
      return revive(key, value, context);
    });
    let quoted = false;
    for (let i = 0; i < body.length; i++) {
      if (body[i] === '\\') i++;
      else if (body[i] === '"') quoted = !quoted;
      else if (!quoted && body[i] === ':' && --fields < 0) invalid('Duplicate JSON field name.');
    }
    return result;
  } catch (error) {
    if (error instanceof ZerobusError) throw error;
    invalid('Expected UTF-8 JSON and valid typed fields.');
  }
}
export function decodeRows(raw: string | Uint8Array): Row[] {
  const rows = parseJson(raw);
  if (!Array.isArray(rows) || !rows.length || !rows.every(plain)) invalid('Expected an array of records.');
  return rows;
}
export function digest(body: string | Uint8Array): string {
  return createHash('sha256').update(body).digest('hex');
}
