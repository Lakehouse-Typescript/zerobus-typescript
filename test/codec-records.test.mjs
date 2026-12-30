import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeRows, encodeRows } from 'zerobus-typescript';

test('escaped field names remain distinct across neighboring records', () => {
  const rows = [
    { fee: 1, ['\\\\\\']: 1, region: '東京' },
    { fee: 2, ['\\"é']: 2, region: '東京' },
    { ['~0']: 3n, ['~1']: -0, ['__proto__']: { ['é\"\\:']: new Date('2028-02-29') } },
  ];
  for (const row of rows.slice(0, 2)) {
    assert.deepEqual(decodeRows(JSON.stringify([row])), [row]);
  }
  const json = JSON.stringify(rows.slice(0, 2));
  assert.deepEqual(decodeRows(json), rows.slice(0, 2));
  assert.deepEqual(decodeRows(Buffer.from(encodeRows(rows))), rows);
  assert.deepEqual(
    decodeRows(String.raw`[{"\u0024zerobuX":1,"~0":"ok","~1":{"\u0024zerobus":["bigint","1"]}}]`),
    [{ $zerobuX: 1, '~0': 'ok', '~1': 1n }],
  );
  assert.throws(() => decodeRows(String.raw`[{"\u007e0":1, "~0":2}]`), {
    code: 'INVALID_ARGUMENT',
    message: /duplicate/i,
  });
});

test('only unquoted number tokens affect decimal validation', () => {
  const note = '2028-02-29: \"1e-400\"\\\\-1.0000000000000001';
  const key = '1e999: \"quoted\"';
  const rows = [{ [key]: [note, -0, 1.25, 0.125, 1e-250, { ['__proto__']: 9007199254740993n }] }];
  const text = JSON.stringify({ [key]: note });
  assert.deepEqual(decodeRows(encodeRows(rows)), rows);
  const values = '[' + text + ', {"d":[-0.0e+2, 125e-2,\n0.1250,1E-250]}]';
  assert.deepEqual(decodeRows(values), [{ [key]: note }, { d: [-0, 1.25, 0.125, 1e-250] }]);
  for (const n of ['1e-400', '9007199254740993', '-0.0000000000000000100000000000000001']) {
    assert.throws(() => decodeRows(values.replace('1E-250', n)), { code: 'INVALID_ARGUMENT' });
  }
});
