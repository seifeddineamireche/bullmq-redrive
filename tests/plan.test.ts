import assert from 'node:assert/strict';
import { test } from 'node:test';
import { groupFailures, planRedrive, RedriveError, type PlanOptions } from '../src/index.js';
import { FakeQueue } from './fake.js';

function example(): FakeQueue {
  const queue = new FakeQueue();
  queue.add('1', 'connect ECONNREFUSED 10.0.0.1:25', { finishedOn: 3000, data: { to: 'a' } });
  queue.add('2', 'User 7 not found', { finishedOn: 1000, name: 'bill' });
  queue.add('3', 'connect ECONNREFUSED 10.0.0.2:25', { finishedOn: 2000, data: { to: 'b' } });
  queue.add('4', 'fine', { state: 'completed' });
  return queue;
}

const ids = async (queue: FakeQueue, options?: PlanOptions) => (await planRedrive(queue, options)).jobs.map((j) => j.id);

test('takes every failed job, the one that failed first comes first', async () => {
  const plan = await planRedrive(example());
  assert.deepEqual(plan.jobs, [
    { id: '2', name: 'bill', failedReason: 'User 7 not found', finishedOn: 1000 },
    { id: '3', name: 'welcome', failedReason: 'connect ECONNREFUSED 10.0.0.2:25', finishedOn: 2000 },
    { id: '1', name: 'welcome', failedReason: 'connect ECONNREFUSED 10.0.0.1:25', finishedOn: 3000 }
  ]);
  assert.equal(plan.scanned, 3);
  assert.deepEqual(plan.groups.map((group) => group.count), [2, 1]);
});

test('filters', async () => {
  const queue = example();
  const [refused] = groupFailures(await queue.getJobs('failed', 0, 10, true));
  assert.deepEqual(await ids(queue, { error: 'econnrefused' }), ['3', '1']);
  assert.deepEqual(await ids(queue, { error: /user \d/gi }), ['2']);
  assert.deepEqual(await ids(queue, { error: /connect/g }), ['3', '1']);
  assert.deepEqual(await ids(queue, { group: refused!.id }), ['3', '1']);
  assert.deepEqual(await ids(queue, { name: 'bill' }), ['2']);
  assert.deepEqual(await ids(queue, { id: ['1', '2', '4', '99'] }), ['2', '1']);
  assert.deepEqual(await ids(queue, { since: 2000 }), ['3', '1']);
  assert.deepEqual(await ids(queue, { until: new Date(2000) }), ['2', '3']);
  assert.deepEqual(await ids(queue, { limit: 2 }), ['2', '3']);
  assert.deepEqual(await ids(queue, { where: (job) => job.data.to === 'b' }), ['3']);
  assert.deepEqual(await ids(queue, { error: 'econnrefused', since: 2500 }), ['1']);
});

test('wrong filters are refused', async () => {
  const wrong: PlanOptions[] = [{ error: '' }, { limit: 0 }, { limit: NaN }, { since: new Date('x') }, { until: NaN }];
  for (const options of wrong) {
    await assert.rejects(planRedrive(example(), options), (error: RedriveError) => error.code === 'invalid-option');
  }
});

test('reads queues of many pages, each job once', async () => {
  const queue = new FakeQueue();
  for (let i = 0; i < 1203; i++) queue.add(`${i}`, 'Boom');
  assert.equal(new Set(await ids(queue)).size, 1203);
});

test('a child runs before its parent, whichever failed first', async () => {
  const queue = new FakeQueue();
  queue.add('9', 'child bull:mail:5 failed', { finishedOn: 1000 });
  queue.add('other', 'Boom', { finishedOn: 1000 });
  queue.add('5', 'child bull:mail:7 failed', { finishedOn: 1000, parentKey: 'bull:mail:9' });
  queue.add('6', 'Boom', { finishedOn: 3000, parentKey: 'bull:mail:9' });
  queue.add('7', 'Boom', { finishedOn: 2000, parentKey: 'bull:mail:5' });
  queue.add('8', 'Boom', { finishedOn: 4000, parentKey: 'bull:other:9' });
  assert.deepEqual(await ids(queue, { includeFlows: true }), ['7', '5', '6', '9', 'other', '8']);
});

test('jobs of flows are left out, unless they are wanted', async () => {
  const queue = example();
  queue.add('child', 'Boom', { parentKey: 'bull:other:1' });
  queue.add('parent', 'child bull:mail:child failed');
  const plan = await planRedrive(queue);
  assert.equal(plan.flowJobs, 2);
  assert.equal(plan.jobs.length, 3);
  assert.equal((await ids(queue, { includeFlows: true })).length, 5);
});

test('the patch is only tried', async () => {
  const queue = new FakeQueue();
  queue.add('1', 'Boom', { data: { to: 'A@X', password: 'p', tags: ['a', 'b'] } });
  queue.add('2', 'Boom', { data: { to: 'c@x', password: 'secret' } });
  queue.add('3', 'Boom', { data: null });
  const plan = await planRedrive(queue, {
    patch: (data) => {
      data.to = data.to.toLowerCase();
      data.password = 'secret';
      data.tags?.pop();
      return data;
    }
  });
  assert.equal(plan.patch!.changed, 1);
  assert.equal(plan.patch!.unchanged, 1);
  assert.equal(plan.patch!.errors.length, 1);
  assert.match(plan.patch!.errors[0]!.message, /null/);
  assert.deepEqual(plan.patch!.previews, [
    {
      id: '1',
      changes: [
        { path: 'to', before: 'A@X', after: 'a@x' },
        { path: 'password', before: '[hidden]', after: '[hidden]' },
        { path: 'tags[1]', before: 'b' }
      ]
    }
  ]);
  assert.deepEqual(queue.jobs.get('1')!.data, { to: 'A@X', password: 'p', tags: ['a', 'b'] });
});

test('a patch that forgets to return, or returns a promise, is an error for that job', async () => {
  const queue = new FakeQueue();
  queue.add('1', 'Boom');
  const nothing = await planRedrive(queue, { patch: () => undefined });
  assert.match(nothing.patch!.errors[0]!.message, /returned nothing/);
  const promise = await planRedrive(queue, { patch: async () => ({}) });
  assert.match(promise.patch!.errors[0]!.message, /returned a promise/);
});

test('secrets are hidden inside new and removed values too', async () => {
  const queue = new FakeQueue();
  queue.add('1', 'Boom', { data: { old: { apiKey: 'k1', n: 1 } } });
  const plan = await planRedrive(queue, { patch: () => ({ auth: { token: 't', user: 'u' }, secret: { a: 1 } }) });
  assert.deepEqual(plan.patch!.previews[0]!.changes, [
    { path: 'old', before: { apiKey: '[hidden]', n: 1 } },
    { path: 'auth', after: { token: '[hidden]', user: 'u' } },
    { path: 'secret', after: '[hidden]' }
  ]);
});
