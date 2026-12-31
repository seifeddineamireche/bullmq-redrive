import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { after, before, describe, test, type TestOptions } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { atLeastVersion } from '../src/connect.js';
import { planRedrive, redrive } from '../src/index.js';
import { run } from '../src/run.js';
import { servers, type Server } from './servers.js';

for (const { name, start } of servers) {
  describe(name, () => {
    let server: Server;
    // One test that hangs must not hide the others.
    const it = (what: string, options: TestOptions | (() => Promise<void>), check?: () => Promise<void>) =>
      typeof options === 'function'
        ? void test(what, { timeout: 20_000 }, options)
        : void test(what, { timeout: 20_000, ...options }, check);
    const open: { close: () => Promise<void> }[] = [];
    let number = 0;

    before(async () => {
      server = await start();
    });
    after(async () => {
      await Promise.all(open.map((item) => item.close()));
      await server?.stop();
    });

    /** A queue whose jobs all failed, and a worker that does `work` from now on. */
    async function failed(jobs: { name?: string; data?: unknown; opts?: object }[], work: (job: any) => unknown = () => {}) {
      const { bullmq, options, extra } = server;
      const queueName = `mail-${process.pid}-${Date.now()}-${number++}`;
      const queue = new bullmq.Queue(queueName, options, ...extra);
      queue.on('error', () => {});
      const state: { work: (job: any) => unknown } = {
        work: (job) => {
          throw new Error(`Cannot reach smtp for ${job.data.to}`);
        }
      };
      const settings = { ...options, ...server.worker, concurrency: 5 };
      const worker = new bullmq.Worker(queueName, async (job: any) => state.work(job), settings, ...extra);
      worker.on('error', () => {});
      open.push(worker, queue);
      if (jobs.length === 0) await queue.waitUntilReady();
      else await queue.addBulk(
        jobs.map((job, i) => ({ name: job.name ?? 'welcome', data: job.data ?? { to: `u${i}@x.io` }, opts: job.opts }))
      );
      while ((await queue.getJobCountByTypes('failed')) < jobs.length) await sleep(50);
      state.work = work;
      return { queue, worker, queueName, state };
    }

    const many = (n: number, opts?: object) => Array.from({ length: n }, () => ({ ...(opts && { opts }) }));

    const cli = (...args: string[]) => cliIn(server.cwd, ...args);

    async function cliIn(cwd: string, ...args: string[]): Promise<{ code: number; out: string; err: string }> {
      let out = '';
      let err = '';
      const code = await run(args, {
        env: { REDIS_URL: server.url },
        cwd,
        out: (text) => (out += `${text}\n`),
        err: (text) => (err += `${text}\n`),
        signal: new AbortController().signal
      });
      return { code, out, err };
    }

    it('redrives jobs with their data patched', async () => {
      const done: unknown[] = [];
      const { queue } = await failed(many(5), (job) => void done.push(job.data));
      const plan = await planRedrive(queue, { error: 'smtp', patch: (data) => ({ ...data, retried: true }) });
      assert.equal(plan.groups[0]!.error, 'Cannot reach smtp for <email>');
      const result = await redrive(queue, plan);
      assert.equal(result.completed, 5);
      assert.deepEqual(done.map((data: any) => data.to).sort(), ['u0@x.io', 'u1@x.io', 'u2@x.io', 'u3@x.io', 'u4@x.io']);
      assert.ok(done.every((data: any) => data.retried === true));
      assert.equal((await queue.getJobCounts('completed', 'failed')).completed, 5);
    });

    it('stops after 3 failures and leaves the other jobs alone', async () => {
      const { queue } = await failed(many(8), () => {
        throw new Error('Still broken');
      });
      const result = await redrive(queue, await planRedrive(queue));
      assert.equal(result.stopped, 'max-failures');
      assert.deepEqual(result.failedAgain.map((job) => job.reason), ['Still broken', 'Still broken', 'Still broken']);
      assert.equal(result.notStarted, 5);
      assert.equal((await planRedrive(queue, { error: 'smtp' })).jobs.length, 5);
    });

    it('a job gets one attempt, or all of them with resetAttempts', async () => {
      const runs: Record<string, number> = {};
      const { queue } = await failed(many(1, { attempts: 3 }), (job) => {
        runs[job.id] = (runs[job.id] ?? 0) + 1;
        throw new Error('Still broken');
      });
      const once = await redrive(queue, await planRedrive(queue));
      const [id] = Object.keys(runs);
      assert.equal(once.failedAgain.length, 1);
      assert.equal(runs[id!], 1);
      await redrive(queue, await planRedrive(queue), { resetAttempts: true });
      // Older versions of BullMQ do not know this option.
      assert.equal(runs[id!], atLeastVersion(server.version, 5, 66) ? 4 : 2);
    });

    it('a job that is removed when it completes counts as gone', async () => {
      const { queue } = await failed(many(2, { removeOnComplete: true }), () => 'ok');
      const result = await redrive(queue, await planRedrive(queue));
      assert.equal(result.gone, 2);
      assert.equal((await queue.getJobCounts('failed')).failed, 0);
    });

    it('a job with a priority runs again too', async () => {
      const { queue } = await failed(many(2, { priority: 5 }), () => 'ok');
      assert.equal((await redrive(queue, await planRedrive(queue))).completed, 2);
    });

    it('jobs of flows are left out, or run again with includeFlows', async () => {
      const { queue, queueName, runs } = await flow();
      const plan = await planRedrive(queue);
      assert.deepEqual([plan.jobs.length, plan.flowJobs], [0, 2]);
      const all = await planRedrive(queue, { includeFlows: true });
      const result = await redrive(queue, all, { inFlight: 1 });
      assert.equal(result.completed, 2);
      assert.deepEqual(runs, ['child', 'parent']);
      const parent = (await queue.getCompleted()).find((job: any) => job.name === 'parent');
      assert.deepEqual(Object.values(parent.returnvalue), ['child of ' + queueName]);
    });

    /** A parent that failed because its child failed. Both will succeed from now on. */
    async function flow() {
      const { bullmq, options, extra } = server;
      const runs: string[] = [];
      const { queue, queueName, worker, state } = await failed([]);
      state.work = () => {
        throw new Error('Boom');
      };
      const producer = new bullmq.FlowProducer(options, ...extra);
      producer.on('error', () => {});
      open.push(producer);
      const child = { name: 'child', queueName, data: {}, opts: { failParentOnFailure: true } };
      await producer.add({ name: 'parent', queueName, children: [child] });
      while ((await queue.getJobCountByTypes('failed')) < 2) await sleep(50);
      state.work = async (job) => {
        runs.push(job.name);
        return job.name === 'parent' ? job.getChildrenValues() : `child of ${queueName}`;
      };
      return { queue, queueName, worker, runs };
    }

    it('a job of a scheduler runs again without a second schedule', async () => {
      const { queue, state } = await failed([]);
      state.work = () => {
        throw new Error('Boom');
      };
      await queue.upsertJobScheduler('tick', { every: 2000 }, { name: 'tick' });
      while ((await queue.getJobCountByTypes('failed')) < 1) await sleep(50);
      state.work = () => 'ok';
      const result = await redrive(queue, await planRedrive(queue));
      assert.ok(result.completed >= 1 && result.completed === result.redriven);
      const { delayed, waiting } = await queue.getJobCounts('delayed', 'waiting');
      assert.ok(delayed + waiting <= 1, `${delayed} delayed, ${waiting} waiting`);
      assert.equal((await queue.getJobSchedulers()).length, 1);
    });

    it('the command line: list, dry run, run', async () => {
      const { queue, queueName } = await failed(many(4), (job) => {
        if (job.data.to === 'u3@x.io') throw new Error('No such mailbox');
      });
      const list = await cli('list', queueName);
      assert.equal(list.code, 0, list.err);
      assert.match(list.out, /^4 failed jobs in "mail-/);
      const group = /^ {2}([0-9a-f]{6}) {2}4 {2}Cannot reach smtp for <email>$/m.exec(list.out)![1]!;

      writeFileSync(join(server.cwd, 'fix.mjs'), 'export default (data) => ({ ...data, to: data.to.toUpperCase() });');
      writeFileSync(join(server.cwd, 'bad.mjs'), 'export const fix = 1;');
      assert.match((await cli('run', queueName, '--all', '--patch', 'bad.mjs')).err, /must export a function/);
      const dry = await cli('run', queueName, '--group', group, '--patch', 'fix.mjs');
      assert.equal(dry.code, 0, dry.err);
      assert.match(dry.out, /The patch changes 4 jobs and leaves 0 as they are/);
      assert.match(dry.out, /to: "u\d@x\.io" -> "U\d@X\.IO"/);
      assert.match(dry.out, /dry run: nothing has changed/);
      assert.equal((await queue.getJobCounts('failed')).failed, 4);
      assert.deepEqual(readdirSync(server.cwd).filter((file) => file.endsWith('.jsonl')), []);

      const real = await cli('run', queueName, '--group', group, '--yes', '--log', 'log.jsonl', '--json');
      assert.equal(real.code, 2, real.err);
      const { result } = JSON.parse(real.out);
      assert.equal(result.completed, 3);
      assert.equal(result.failedAgain[0].reason, 'No such mailbox');
      assert.match(real.err, /failed again: No such mailbox/);
      const log = readFileSync(join(server.cwd, 'log.jsonl'), 'utf8').trim().split('\n').map((line) => JSON.parse(line));
      const jobs = log.filter((line) => line.event === 'before').map((line) => line.job);
      assert.deepEqual(jobs.map((job) => job.data.to).sort(), ['u0@x.io', 'u1@x.io', 'u2@x.io', 'u3@x.io']);
      assert.equal(log.filter((line) => line.event === 'completed').length, 3);
      assert.match((await cli('run', queueName, '--all', '--yes', '--log', 'log.jsonl')).err, /Cannot create the log/);
      assert.ok(existsSync(join(server.cwd, 'log.jsonl')));
    });

    it('the command line: --restore goes back to the data before a wrong patch', async () => {
      const done: string[] = [];
      const { queue, queueName } = await failed(many(5), (job) => {
        if (!job.data.to.includes('@')) throw new Error('No address');
        done.push(job.data.to);
      });
      const data = async () => (await queue.getFailed()).map((job: any) => job.data.to).sort();
      writeFileSync(join(server.cwd, 'wrong.mjs'), 'export default (data) => ({ to: "nobody" });');
      writeFileSync(join(server.cwd, 'better.mjs'), 'export default (data) => { data.to = data.to.replace("x.io", "y.io"); return data; };');
      const wrong = await cli('run', queueName, '--all', '--patch', 'wrong.mjs', '--yes', '--log', 'wrong.jsonl');
      assert.equal(wrong.code, 2, wrong.err);
      assert.deepEqual((await data()).filter((to: string) => to !== 'nobody').length, 2);
      const back = ['run', queueName, '--restore', 'wrong.jsonl'];

      const dry = await cli(...back);
      assert.equal(dry.code, 0, dry.err);
      assert.match(dry.out, /^5 failed jobs in "mail-.*, 3 chosen/);
      assert.match(dry.out, /The log changes 3 jobs and leaves 0 as they are/);
      assert.match(dry.out, /to: "nobody" -> "u\d@x\.io"/);
      assert.doesNotMatch(dry.out, /The log holds/);
      assert.match((await cli(...back, '--patch', 'better.mjs')).out, /The patch changes 3 jobs[^]*to: "nobody" -> "u\d@y\.io"/);
      assert.equal(done.length, 0);

      assert.equal((await cli(...back, '--limit', '1', '--yes', '--no-log')).code, 0);
      assert.match(done.join(), /^u\d@x\.io$/);
      const rest = await cli(...back, '--patch', 'better.mjs', '--yes', '--no-log');
      assert.equal(rest.code, 0, rest.err);
      assert.match(rest.out, /The log holds 3 jobs\. Those that are not chosen stay as they are\./);
      assert.match(done.slice(1).sort().join(), /^u\d@y\.io,u\d@y\.io$/);
      const left = await data();
      assert.equal(left.length, 2);
      assert.ok(left.every((to: string) => to.endsWith('@x.io')));
    });

    it('the command line: --restore takes no job of another queue', async () => {
      const first = await failed(many(2), () => {
        throw new Error('Still broken');
      });
      assert.equal((await cli('run', first.queueName, '--all', '--yes', '--log', 'first.jsonl')).code, 2);
      const second = await failed(many(2));
      const ids = async (queue: any) => (await queue.getFailed()).map((job: any) => job.id).sort();
      if (server.url.startsWith('redis')) assert.deepEqual(await ids(second.queue), await ids(first.queue));
      assert.match((await cli('run', second.queueName, '--restore', 'first.jsonl')).out, /, 0 chosen/);
      assert.match((await cli('run', first.queueName, '--restore', 'first.jsonl')).out, /, 2 chosen/);
    });

    it('the command line: "list" and a dry run change nothing at all', async () => {
      const { worker, queueName } = await failed(many(3, { attempts: 2 }));
      await worker.close();
      const before = await server.contents(queueName);
      assert.ok(before.length > 3, `${before.length} entries`);
      assert.equal((await cli('list', queueName)).code, 0);
      writeFileSync(join(server.cwd, 'dry.mjs'), 'export default (data) => ({ ...data, to: "changed" });');
      const dry = await cli('run', queueName, '--all', '--patch', 'dry.mjs', '--reset-attempts');
      if (atLeastVersion(server.version, 5, 66)) {
        assert.match(dry.out, /The patch changes 3 jobs/);
        // The PostgreSQL of these tests has one session for all, so BullMQ cannot count the workers there.
        if (server.url.startsWith('redis')) assert.match(dry.err, /no worker of this queue seems to be connected/);
      } else {
        assert.match(dry.err, /--reset-attempts needs BullMQ 5\.66/);
      }
      assert.deepEqual(await server.contents(queueName), before);
    });

    it('the command line refuses a queue of another major version', async () => {
      const { queueName } = await failed(many(1));
      const { code, err } = await cliIn(server.otherCwd, 'run', queueName, '--all', '--yes');
      assert.equal(code, 1);
      assert.match(err, /This queue was last used by BullMQ \d|PostgreSQL needs BullMQ 6/);
    });

    it('Ctrl+C stops the command line', { skip: process.platform === 'win32' && 'Windows has no signals' }, async () => {
      let release = () => {};
      const never = new Promise<void>((resolve) => (release = resolve));
      const { queue, queueName } = await failed(many(3), () => never);
      const file = fileURLToPath(new URL('../src/cli.js', import.meta.url));
      const child = spawn(process.execPath, [file, 'run', queueName, '--all', '--yes', '--no-log'], {
        cwd: server.cwd,
        env: { ...process.env, REDIS_URL: server.url }
      });
      let out = '';
      child.stdout.on('data', (text) => (out += text));
      const ended = once(child, 'exit');
      while ((await queue.getJobCountByTypes('active')) < 1) await sleep(50);
      child.kill('SIGINT');
      const [code] = await ended;
      release();
      assert.equal(code, 2);
      assert.match(out, /1 not finished yet\nStopped by you\.\n2 jobs not touched\./);
    });

    it('the command line says that there is nothing to do', async () => {
      const empty = await cli('list', 'no-such-queue');
      assert.equal(empty.code, 0);
      assert.match(empty.out, /No failed jobs in "no-such-queue"\. If your project sets a prefix/);
    });
  });
}
