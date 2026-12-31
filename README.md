# bullmq-redrive

[![CI](https://github.com/seifeddineamireche/bullmq-redrive/actions/workflows/ci.yml/badge.svg)](https://github.com/seifeddineamireche/bullmq-redrive/actions/workflows/ci.yml)
[![npm](https://img.shields.io/npm/v/bullmq-redrive)](https://www.npmjs.com/package/bullmq-redrive)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Run failed [BullMQ](https://docs.bullmq.io) jobs again, safely.

A mail server was down for an hour, and now 1,204 jobs are in the failed set. `queue.retryJobs()` puts them all back at once:
the jobs that failed for another reason too, and all 1,204 fail a second time if the problem is not solved yet.

bullmq-redrive

- **groups** the failed jobs by error, so you see what went wrong and how often;
- shows a **dry run** first: nothing changes until you add `--yes`;
- **starts with one job**, and lets more run at the same time only while they succeed;
- **stops** after 3 jobs failed again. When the problem is not solved yet, only those 3 jobs were touched;
- can **change the data** of the jobs on the way, and shows you the changes before;
- **keeps a copy** of each job as it was.

It works from the terminal and as a TypeScript library, and has no dependencies besides your own BullMQ.

> Not made or endorsed by the authors of BullMQ.

## In the terminal

Run it in the folder of your project, so that it uses the BullMQ version of the project. It needs BullMQ 5.21 or later and
Node.js 20 or later.

```sh
npm install --save-dev bullmq-redrive
export REDIS_URL=redis://localhost:6379
npx bullmq-redrive list emails
```

```text
14 failed jobs in "emails"

  bcbe07  11  getaddrinfo ENOTFOUND smtp.old-host.example for <email>
              welcome, 2026-12-29 14:35 UTC
              for example 14, 13, 11
  b0298b   3  Request failed with status code 502 (invoice <n>)
              invoice, 2026-12-29 14:35 UTC
              for example 12, 8, 4

Next: bullmq-redrive run emails --group bcbe07
```

These 11 jobs hold the name of a mail server that no longer exists. A small file gives them the new one:

```js
// fix.mjs
export default (data) => ({ ...data, host: 'smtp.new-host.example' });
```

```sh
npx bullmq-redrive run emails --group bcbe07 --patch fix.mjs
```

```text
14 failed jobs in "emails", 11 chosen

  bcbe07  11  getaddrinfo ENOTFOUND smtp.old-host.example for <email>
              welcome, 2026-12-29 14:35 UTC
              for example 14, 13, 11

The patch changes 11 jobs and leaves 0 as they are.
  Job 1
    host: "smtp.old-host.example" -> "smtp.new-host.example"
  ...

This was a dry run: nothing has changed. Add --yes to run 11 jobs again.
```

With `--yes` it runs them, and ends with:

```text
11 jobs put back in the queue:
  11 completed
```

### Choose jobs

A job must fit all the filters that you use.

| Option | Takes jobs |
| --- | --- |
| `--group <id>` | of a group that `list` shows. Can be repeated |
| `--error <text>` | with this text in the error, or a pattern: `--error "/time(d )?out/i"` |
| `--name <name>` | with this name. Can be repeated |
| `--id <id>` | with this id. Can be repeated |
| `--since <time>`, `--until <time>` | that failed in this time: `2h`, `30m`, `1d` or `2026-12-29T10:00Z` |
| `--limit <n>` | up to this number, those that failed first |
| `--all` | all failed jobs. Needed when you use no other filter |
| `--flows` | of [flows](#flows) too |

### Choose the pace

| Option | Default | |
| --- | --- | --- |
| `--max-failures <n>` | 3 | Stop when this many jobs failed again |
| `--in-flight <n>` | 10 | Jobs that wait or run at one time, at most |
| `--rate <n>` | none | Jobs per second, at most |
| `--timeout <time>` | `60s` | Stop when no job finishes for this long. Use more for slow jobs |
| `--reset-attempts` | off | Give the jobs all their `attempts` again. Without it, they get one. Needs BullMQ 5.66 |

Ctrl+C stops it too. Jobs that are already back in the queue still run.

### The log

With `--yes`, each job is written to `redrive-<queue>-<time>.jsonl` before it is touched, with its data, options, error and
stack trace, and then how it ended. **This file holds the data of your jobs**, so treat it like your database. `--log <file>`
sets another name, and `--no-log` turns it off.

If a patch was wrong, `--restore` takes the failed jobs of a log and gives them the data that they had before that run:

```sh
npx bullmq-redrive run emails --restore redrive-emails-20261229-143538.jsonl --patch better-fix.mjs
```

With `--patch`, the patch gets that old data, so you can try a better one right away. Without it, the jobs run again as they
were. This is a dry run first too. Jobs that completed in the meantime stay as they are, and so do jobs that only have the same
id: the name and the time when the job was added must also be those of the log.

### Connection

`REDIS_URL` or `--url` takes `redis://`, `rediss://` (TLS) and, with BullMQ 6, `postgres://`. A URL with a password is better in
`REDIS_URL`, because other users of the computer can see the options of a program. If your project sets a prefix for its
queues, add `--prefix`. Redis Cluster and Sentinel need the library, with your own `Queue`.

`--json` prints JSON. The exit code is 0 when all went well, 2 when it stopped early or some jobs did not succeed, and 1 after
an error.

## In your code

```ts
import { Queue } from 'bullmq';
import { planRedrive, redrive } from 'bullmq-redrive';

const queue = new Queue('emails', { connection: { host: 'localhost' } });

// Reads only.
const plan = await planRedrive(queue, {
  error: 'ENOTFOUND smtp.old-host.example',
  patch: (data) => ({ ...data, host: 'smtp.new-host.example' })
});
console.log(plan.jobs.length, plan.groups, plan.patch?.previews);

// Runs exactly the jobs of the plan. Those that changed in the meantime are skipped.
const result = await redrive(queue, plan, {
  maxFailures: 3,
  inFlight: 10,
  backup: async (job) => saveSomewhere(job)
});
console.log(result.completed, result.failedAgain, result.stopped);
```

`planRedrive()` also takes `group`, `name`, `id`, `since`, `until`, `limit`, `includeFlows` and `where: (job) => boolean`.
`redrive()` also takes `rate`, `timeout`, `resetAttempts`, `onEvent` and an `AbortSignal` as `signal`. All of them are
described in [types.ts](src/types.ts).

## Good to know

- **A job can have done half of its work before it failed.** It starts from the beginning again, as with every retry in
  BullMQ. Make sure that nobody is charged twice.
- Nothing runs without a worker. bullmq-redrive does not run your jobs, it puts them back in the queue and watches them.
- New jobs share the workers with the old ones. In a busy queue, use a small `--in-flight`.
- Jobs with `removeOnComplete: true` are gone when they finish, so they are counted as "finished and removed", not as
  completed.
- Errors are grouped by their first line. Numbers, ids, dates, IP and email addresses in it are replaced, but status codes are
  kept: `status code 404` and `status code 500` are two groups.
- In the dry run, values of keys such as `password`, `token` or `apiKey` are hidden. Other values are shown as they are, and
  the log hides nothing.
- Between the last check of a job and its retry, a few milliseconds pass. If someone else retries the same job in that moment,
  BullMQ refuses the second retry, but a patch may already have changed its data. The job is then listed as skipped, with a
  note.
- BullMQ Pro and Bull (the older library) are not supported.

### Flows

Jobs of a [flow](https://docs.bullmq.io/guide/flows) are left out by default: children, and parents that failed because of a
child. A parent that runs again before its children have completed runs without their results, and can run once more when
they complete. If you add `--flows`, choose all the jobs of the flow and use `--in-flight 1`, so that they run in the order in
which they failed: children first.

## Tests

`npm test` runs the real BullMQ 6 on a PostgreSQL inside the test process ([PGlite](https://pglite.dev)), so it needs no
server. With `TEST_REDIS_URL`, the same tests also run on that Redis server with BullMQ 5 and 6. CI does this with Redis 7
and 8 and Valkey 8.

## License

[MIT](LICENSE)
