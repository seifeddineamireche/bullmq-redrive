import assert from 'node:assert/strict';
import { test } from 'node:test';
import { groupFailures, normalizeError } from '../src/index.js';

const same: [string, string, string][] = [
  ['numbers', 'User 12 not found', 'User 13 not found'],
  ['uuids', 'No order 3f2504e0-4f89-11d3-9a0c-0305e82c3301', 'No order 9b2c1a7e-0d1f-4c55-8a51-1d2f3c4b5a69'],
  ['object ids', 'No doc 507f1f77bcf86cd799439011', 'No doc 65a1b2c3d4e5f60718293a4b'],
  ['email addresses', 'Cannot reach smtp for ali@example.com', 'Cannot reach smtp for sara.b+x@mail.example.org'],
  ['addresses', 'connect ECONNREFUSED 10.0.0.1:5432', 'connect ECONNREFUSED 10.0.0.27:5433'],
  ['IPv6 addresses', 'connect ECONNREFUSED ::1:6379', 'connect ECONNREFUSED 2607:f8b0:4006:80a::200e:6380'],
  ['full IPv6 addresses', 'connect ETIMEDOUT 2001:db8:0:0:1:0:0:1:443', 'connect ETIMEDOUT 2001:db8:a:b:c:d:e:f:443'],
  ['dates', 'Token expired at 2026-12-29T10:00:00.123Z', 'Token expired at 2026-12-30T11:22:33Z'],
  ['times with a unit', 'timeout of 5000ms exceeded', 'timeout of 10000ms exceeded'],
  ['the lines after the first', 'Boom\n    at a.js:1', 'Boom\n    at b.js:2']
];
for (const [what, a, b] of same) {
  test(`errors that differ only in ${what} are one group`, () => {
    assert.equal(normalizeError(a), normalizeError(b));
  });
}

const different: [string, string][] = [
  ['Request failed with status code 404', 'Request failed with status code 500'],
  ['HTTP 429', 'HTTP 503'],
  ['Bad answer: HTTP/1.1 404', 'Bad answer: HTTP/1.1 502'],
  ['MySQL error 1062', 'MySQL error 1213'],
  ['E11000 duplicate key', 'E12000 duplicate key'],
  ['P2002', 'P2025'],
  ['No member a::b', 'No member c::d'],
  ['Device 0A:1B:2C:3D:4E:5F is offline', 'Device 0A:1B:2C:3D:4E:60 is offline']
];
for (const [a, b] of different) {
  test(`"${a}" and "${b}" stay apart`, () => {
    assert.notEqual(normalizeError(a), normalizeError(b));
  });
}

test('the text of a group can be read', () => {
  assert.equal(normalizeError('User 12 (ali@example.com)  has 3.5 MB'), 'User <n> (<email>) has <n> MB');
  assert.equal(normalizeError('deadbeef is a word, 12 is not'), 'deadbeef is a word, <n> is not');
  assert.equal(normalizeError('x'.repeat(500)).length, 200);
});

test('IPv6 addresses are found in every place where Node.js puts them', () => {
  assert.equal(normalizeError('listen EADDRINUSE: address already in use :::3000'), 'listen EADDRINUSE: address already in use <ip>');
  assert.equal(normalizeError('connect ENETUNREACH 2001:db8::8329:443 - Local (:::0)'), 'connect ENETUNREACH <ip> - Local (<ip>)');
  assert.equal(normalizeError('connect EHOSTUNREACH fe80::1ff:fe23:4567:890a%eth0:25'), 'connect EHOSTUNREACH <ip>');
  assert.equal(normalizeError('http://[2001:db8::1]:8080/ gave no answer'), 'http://[<ip>]:<n>/ gave no answer');
  assert.equal(normalizeError('::ffff:10.0.0.7: closed by the peer ::1.'), '<ip>: closed by the peer <ip>.');
  assert.equal(normalizeError('12:30:45 is not 1:2:3'), '<n>:<n>:<n> is not <n>:<n>:<n>');
});

test('a very long error without spaces takes no time', () => {
  const start = performance.now();
  for (const text of ['a', '1', '.', '@', ':', 'a1', 'a.', '1.', '1:', '::1 ', 'error ', 'code ']) normalizeError(text.repeat(20_000));
  assert.ok(performance.now() - start < 1500, `${performance.now() - start} ms`);
});

test('groups have counts, names, times and the jobs that failed last', () => {
  const groups = groupFailures([
    { id: '1', name: 'welcome', failedReason: 'User 1 not found', finishedOn: 30 },
    { id: '2', name: 'bill', failedReason: 'User 2 not found', finishedOn: 10 },
    { id: '3', name: 'welcome', failedReason: 'User 3 not found', finishedOn: 40 },
    { id: '4', name: 'welcome', failedReason: 'User 4 not found', finishedOn: 20 },
    { id: '5', name: 'welcome', failedReason: undefined, finishedOn: 5 },
    { id: '6', name: '__proto__', failedReason: '  ', finishedOn: undefined }
  ]);
  assert.equal(groups.length, 2);
  const [first, second] = groups;
  assert.match(first!.id, /^[0-9a-f]{6}$/);
  assert.deepEqual(
    { ...first, id: '' },
    {
      id: '',
      error: 'User <n> not found',
      count: 4,
      names: { welcome: 3, bill: 1 },
      firstFailedAt: 10,
      lastFailedAt: 40,
      sampleIds: ['3', '1', '4']
    }
  );
  assert.equal(second!.error, '(no error message)');
  assert.deepEqual(Object.entries(second!.names), [['welcome', 1], ['__proto__', 1]]);
});
