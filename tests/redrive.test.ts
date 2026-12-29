import assert from 'node:assert/strict';
import { test } from 'node:test';
import { planRedrive, redrive, RedriveError, type JobSnapshot, type RedriveEvent } from '../src/index.js';
import { FakeQueue } from './fake.js';

function filled(jobs: number, work?: ConstructorParameters<typeof FakeQueue>[0]): FakeQueue {
  const queue = new FakeQueue(work);
  for (let i = 1; i <= jobs; i++) queue.add(`${i}`, 'Boom', { data: { n: i } });
  return queue;
}

test('redrives every job in order', async () => {
  const queue = filled(12);
  const events: RedriveEvent[] = [];
  const result = await redrive(queue, await planRedrive(queue), { onEvent: (event) => events.push(event) });
  assert.deepEqual(result, {
    redriven: 12, completed: 12, gone: 0, failedAgain: [], skipped: [], pending: [], notStarted: 0
  });
  assert.deepEqual(queue.runs, Array.from({ length: 12 }, (_, i) => `${i + 1}`));
  assert.equal(events.length, 24);
  assert.equal(queue.jobs.get('1')!.retryOptions, undefined);
});

test('touches only 3 jobs when they all fail again', async () => {
  const queue = filled(50, () => ({ state: 'failed', reason: 'Still broken' }));
  const result = await redrive(queue, await planRedrive(queue));
  assert.equal(result.stopped, 'max-failures');
  assert.deepEqual(queue.runs, ['1', '2', '3']);
  assert.deepEqual(result.failedAgain[0], { id: '1', reason: 'Still broken' });
  assert.equal(result.notStarted, 47);
});

test('starts with one job and never passes the limit', async () => {
  const queue = filled(30);
  const running: number[] = [];
  queue.work = () => {
    running.push(queue.running);
    return { state: 'completed' };
  };
  queue.duration = 30;
  await redrive(queue, await planRedrive(queue), { inFlight: 4 });
  assert.deepEqual(running.slice(0, 3), [1, 1, 2]);
  assert.equal(queue.maxRunning, 4);
});

test('waits for the running jobs after it stopped', async () => {
  const queue = filled(20, (job) => (Number(job.id) > 6 ? { state: 'failed', reason: 'x' } : { state: 'completed' }));
  const result = await redrive(queue, await planRedrive(queue), { maxFailures: 1 });
  assert.equal(result.stopped, 'max-failures');
  assert.equal(result.pending.length, 0);
  assert.equal(result.completed + result.failedAgain.length, result.redriven);
  assert.equal(result.redriven + result.notStarted, 20);
});

test('patches the data before the job runs, and keeps the job as it was', async () => {
  const seen: unknown[] = [];
  const queue = filled(2, (job) => {
    seen.push(job.data);
    return { state: 'completed' };
  });
  const before: JobSnapshot[] = [];
  const plan = await planRedrive(queue, { patch: (data) => ({ ...data, fixed: true }) });
  await redrive(queue, plan, { backup: (job) => void before.push(job), resetAttempts: true });
  assert.deepEqual(seen, [{ n: 1, fixed: true }, { n: 2, fixed: true }]);
  assert.deepEqual(before[0], {
    id: '1', name: 'welcome', data: { n: 1 }, opts: {}, timestamp: 1, failedReason: 'Boom', finishedOn: 1000,
    attemptsMade: 3, stacktrace: []
  });
  assert.deepEqual(queue.jobs.get('1')!.retryOptions, { resetAttemptsMade: true, resetAttemptsStarted: true });
});

test('does not write the data when the patch changes nothing', async () => {
  const queue = filled(1);
  const plan = await planRedrive(queue, { patch: (data) => ({ ...data }) });
  const { data } = queue.jobs.get('1')!;
  await redrive(queue, plan);
  assert.equal(queue.jobs.get('1')!.data, data);
});

test('skips jobs that changed after the plan', async () => {
  const queue = filled(4);
  const plan = await planRedrive(queue, { patch: (data) => (data.n === 4 ? undefined : data) });
  queue.jobs.delete('1');
  queue.jobs.get('2')!.finishedOn = 5;
  queue.jobs.get('3')!.state = 'active';
  const result = await redrive(queue, plan);
  assert.deepEqual(result.skipped.map(({ id, why }) => [id, why]), [
    ['1', 'missing'], ['2', 'changed'], ['3', 'changed'], ['4', 'patch']
  ]);
  assert.equal(result.redriven, 0);
  assert.deepEqual(queue.runs, []);
});

test('skips a job that someone else retries at the same moment', async () => {
  const queue = filled(2);
  const plan = await planRedrive(queue, { patch: (data) => ({ ...data, x: 1 }) });
  const result = await redrive(queue, plan, {
    backup: (job) => {
      if (job.id === '1') queue.jobs.get('1')!.state = 'active';
    }
  });
  assert.equal(result.skipped[0]!.why, 'retry');
  assert.match(result.skipped[0]!.message, /already changed/);
  assert.equal(result.completed, 1);
});

test('a job that was removed after it finished counts as gone', async () => {
  const queue = filled(3, () => ({ state: 'unknown' }));
  const result = await redrive(queue, await planRedrive(queue));
  assert.equal(result.gone, 3);
  assert.equal(result.completed, 0);
});

test('stops when no job finishes in time', async () => {
  const queue = filled(5, () => undefined);
  const result = await redrive(queue, await planRedrive(queue), { timeout: 600 });
  assert.equal(result.stopped, 'timeout');
  assert.deepEqual(result.pending, ['1']);
  assert.equal(result.notStarted, 4);
});

test('can be stopped from outside', async () => {
  const queue = filled(5, () => undefined);
  const start = Date.now();
  const result = await redrive(queue, await planRedrive(queue), { signal: AbortSignal.timeout(400) });
  assert.equal(result.stopped, 'aborted');
  assert.deepEqual(result.pending, ['1']);
  assert.ok(Date.now() - start < 2000);
  const none = await redrive(queue, await planRedrive(queue), { signal: AbortSignal.abort() });
  assert.deepEqual([none.redriven, none.notStarted, none.stopped], [0, 4, 'aborted']);
});

test('keeps to the rate', async () => {
  const queue = filled(5);
  const start = Date.now();
  await redrive(queue, await planRedrive(queue), { rate: 4 });
  assert.ok(Date.now() - start >= 1000, `${Date.now() - start} ms`);
});

test('a backup that fails leaves the job alone and says what was done', async () => {
  const queue = filled(3);
  const plan = await planRedrive(queue, { patch: () => ({ changed: true }) });
  const failing = redrive(queue, plan, {
    backup: (job) => {
      if (job.id === '2') throw new Error('The disk is full');
    }
  });
  await assert.rejects(failing, (error: RedriveError) => {
    assert.equal(error.code, 'backup-failed');
    assert.match(error.message, /job 2 failed: The disk is full/);
    assert.equal(error.result!.redriven, 1);
    assert.equal(error.result!.notStarted, 2);
    return true;
  });
  assert.deepEqual(queue.jobs.get('2')!.data, { n: 2 });
  assert.equal(queue.jobs.get('2')!.state, 'failed');
});

test('a lost connection ends the run and says what was done', async () => {
  const queue = filled(3);
  const plan = await planRedrive(queue);
  queue.work = () => {
    queue.getJobState = async () => {
      throw new Error('Connection is closed.');
    };
    return { state: 'completed' };
  };
  await assert.rejects(redrive(queue, plan), (error: RedriveError) => {
    assert.equal(error.code, 'queue-failed');
    assert.deepEqual(error.result!.pending, ['1']);
    return true;
  });
});

test('refuses a paused queue, another queue and wrong options', async () => {
  const queue = filled(1);
  const plan = await planRedrive(queue);
  const code = (expected: string) => (error: RedriveError) => error.code === expected;
  await assert.rejects(redrive(queue, { ...plan, queue: 'other' }), code('wrong-queue'));
  for (const options of [{ maxFailures: 0 }, { inFlight: NaN }, { timeout: -1 }, { rate: 0 }]) {
    await assert.rejects(redrive(queue, plan, options), code('invalid-option'));
  }
  queue.paused = true;
  await assert.rejects(redrive(queue, plan), code('paused'));
  assert.deepEqual(queue.runs, []);
});
