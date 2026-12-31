import assert from 'node:assert/strict';
import { test } from 'node:test';
import { atLeastVersion, checkVersion, parseUrl } from '../src/connect.js';
import { duration, run, summary } from '../src/run.js';

async function cli(args: string[], env: Record<string, string> = {}) {
  let out = '';
  let err = '';
  const code = await run(args, {
    env,
    cwd: process.cwd(),
    out: (text) => (out += text),
    err: (text) => (err += text),
    signal: new AbortController().signal
  });
  return { code, out, err };
}

test('help and version', async () => {
  assert.match((await cli([])).out, /bullmq-redrive list <queue>/);
  assert.match((await cli(['run', 'mail', '--help'])).out, /--max-failures/);
});

const wrong: [string[], RegExp][] = [
  [['retry', 'mail'], /Unknown command "retry"/],
  [['list'], /Which queue/],
  [['list', 'a', 'b'], /One queue at a time/],
  [['list', 'mail', '--yes'], /"list" has no option --yes/],
  [['run', 'mail', '--nope'], /--nope/],
  [['run', 'mail'], /Which jobs\?/],
  [['run', 'mail', '--error', ''], /must not be empty/],
  [['run', 'mail', '--error', '/(/'], /--error: Invalid regular expression/],
  [['run', 'mail', '--since', 'yesterday'], /--since: "yesterday" is not a time/],
  [['run', 'mail', '--since', '12'], /is not a time/],
  [['run', 'mail', '--all', '--limit', '1.5'], /--limit: "1.5" is not a whole number/],
  [['run', 'mail', '--all', '--rate', '0'], /--rate: "0"/],
  [['run', 'mail', '--all', '--timeout', '60'], /--timeout: "60" is not a time/],
  [['run', 'mail', '--all', '--in-flight', '0'], /--in-flight/],
  [['run', 'mail', '--all', '--log', 'a', '--no-log'], /not both/],
  [['run', 'mail', '--all', '--patch', 'no-such-file.mjs'], /Cannot load the patch/],
  [['run', 'mail', '--restore', 'no-such-file.jsonl'], /Cannot read the log: ENOENT/],
  [['run', 'mail', '--restore', 'README.md'], /is not a log of bullmq-redrive: line 1 is not JSON/],
  [['list', 'mail', '--restore', 'log.jsonl'], /"list" has no option --restore/]
];
for (const [args, message] of wrong) {
  test(`refuses: ${args.join(' ')}`, async () => {
    const { code, err, out } = await cli(args, { REDIS_URL: 'redis://127.0.0.1:1' });
    assert.equal(code, 1);
    assert.match(err, message);
    assert.equal(out, '');
  });
}

for (const url of ['redis://me:hunter2@127.0.0.1:1', 'postgres://me:hunter2@127.0.0.1:1/db']) {
  test(`says quickly that ${new URL(url).protocol} does not answer`, async () => {
    const start = Date.now();
    const { code, err } = await cli(['list', 'mail', '--url', url]);
    assert.equal(code, 1);
    assert.match(err, /Cannot open the queue: connect ECONNREFUSED/);
    assert.ok(!err.includes('hunter2'));
    assert.ok(Date.now() - start < 8000, `${Date.now() - start} ms`);
  });
}

test('needs a server', async () => {
  assert.match((await cli(['list', 'mail'])).err, /Set REDIS_URL/);
});

test('connection URLs', () => {
  assert.deepEqual(parseUrl('redis://localhost'), { kind: 'redis', connection: { host: 'localhost', port: 6379 } });
  assert.deepEqual(parseUrl('rediss://me:p%40ss@db.example.com:6380/2'), {
    kind: 'redis',
    connection: { host: 'db.example.com', port: 6380, username: 'me', password: 'p@ss', db: 2, tls: {} }
  });
  assert.deepEqual(parseUrl('redis://[::1]:7000/'), { kind: 'redis', connection: { host: '::1', port: 7000 } });
  assert.equal(parseUrl('postgres://u:p@h/db').kind, 'postgres');
  assert.throws(() => parseUrl('http://localhost'), /must start with redis/);
  assert.throws(() => parseUrl('redis://localhost/jobs'), /not a Redis database number/);
});

test('a wrong URL is not repeated, because it can hold a password', () => {
  assert.throws(
    () => parseUrl('user:hunter2@host:x'),
    (error: Error) => !error.message.includes('hunter2')
  );
});

test('versions', () => {
  checkVersion('bullmq:5.81.6', '5.12.0');
  checkVersion(null, '6.0.0');
  assert.throws(() => checkVersion('bullmq:5.81.6', '6.9.7'), /npm install bullmq@5/);
  assert.throws(() => checkVersion('bullmq-pro:7.1.0', '6.9.7'), /belongs to bullmq-pro/);
  assert.equal(atLeastVersion('5.66.0', 5, 66), true);
  assert.equal(atLeastVersion('5.65.1', 5, 66), false);
  assert.equal(atLeastVersion('6.0.0', 5, 66), true);
});

test('times', () => {
  assert.deepEqual(['500ms', '30s', '1.5h', '2d'].map((text) => duration(text, '--x')), [500, 30_000, 5_400_000, 172_800_000]);
});

test('the summary', () => {
  const text = summary({
    redriven: 1204,
    completed: 1200,
    gone: 0,
    failedAgain: [{ id: '1', reason: 'x' }],
    skipped: [{ id: '2', why: 'missing', message: '' }],
    pending: ['3', '4', '5'],
    notStarted: 9,
    stopped: 'aborted'
  });
  assert.equal(
    text,
    '1,204 jobs put back in the queue:\n  1,200 completed\n  1 failed again\n  3 not finished yet\n' +
      '1 job skipped.\nStopped by you.\n9 jobs not touched.'
  );
});
