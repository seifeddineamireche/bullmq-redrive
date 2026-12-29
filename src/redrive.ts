import { isDeepStrictEqual } from 'node:util';
import { toJson } from './diff.js';
import { messageOf, RedriveError } from './error.js';
import { reasonOf } from './groups.js';
import { applyPatch } from './plan.js';
import type {
  JobSnapshot,
  Plan,
  PlannedJob,
  RedriveJob,
  RedriveOptions,
  RedriveQueue,
  RedriveResult,
  SkipReason
} from './types.js';

const POLL = 250;

/**
 * Puts the jobs of a plan back in the queue, a few at a time, and watches how they end.
 *
 * It starts with one job. Each job that succeeds lets one more run at the same time, up to `inFlight`. So when the
 * problem is not solved yet, only `maxFailures` jobs are touched.
 */
export async function redrive(queue: RedriveQueue, plan: Plan, options: RedriveOptions = {}): Promise<RedriveResult> {
  const maxFailures = atLeast(options.maxFailures ?? 3, 1, 'maxFailures');
  const inFlight = atLeast(options.inFlight ?? 10, 1, 'inFlight');
  const timeout = atLeast(options.timeout ?? 60_000, 1, 'timeout');
  if (options.rate !== undefined && !(options.rate > 0)) {
    throw new RedriveError('invalid-option', 'rate must be greater than 0.');
  }
  const interval = options.rate === undefined ? 0 : 1000 / options.rate;
  const { signal } = options;
  if (plan.queue !== queue.name) {
    throw new RedriveError('wrong-queue', `The plan is for the queue "${plan.queue}", not for "${queue.name}".`);
  }
  if (await queue.isPaused()) {
    throw new RedriveError('paused', `The queue "${queue.name}" is paused, so no job would run. Resume it first.`);
  }

  const result: RedriveResult = {
    redriven: 0,
    completed: 0,
    gone: 0,
    failedAgain: [],
    skipped: [],
    pending: [],
    notStarted: plan.jobs.length
  };
  const pending = new Set<string>();
  let window = 1;
  let next = 0;
  let nextSendAt = 0;
  let lastProgress = Date.now();

  const skip = (id: string, why: SkipReason, message: string) => {
    result.skipped.push({ id, why, message });
    options.onEvent?.({ type: 'skipped', id, why, message });
  };

  const send = async (planned: PlannedJob): Promise<void> => {
    const { id } = planned;
    const job = await queue.getJob(id);
    if (!job) return skip(id, 'missing', 'The job is no longer in the queue.');
    if ((job.finishedOn ?? null) !== planned.finishedOn || (await queue.getJobState(id)) !== 'failed') {
      return skip(id, 'changed', 'The job was retried or failed again after the plan was made.');
    }

    let data: unknown;
    let patched = false;
    if (plan.patch) {
      try {
        data = applyPatch(plan.patch.apply, job);
      } catch (error) {
        return skip(id, 'patch', messageOf(error));
      }
      patched = !isDeepStrictEqual(data, toJson(job.data));
    }

    try {
      await options.backup?.(snapshot(id, job));
    } catch (error) {
      throw new RedriveError('backup-failed', `The backup of job ${id} failed: ${messageOf(error)}`, { cause: error });
    }

    if (patched) await job.updateData(data);
    try {
      await (options.resetAttempts
        ? job.retry('failed', { resetAttemptsMade: true, resetAttemptsStarted: true })
        : job.retry('failed'));
    } catch (error) {
      // BullMQ refuses when the job is gone or was retried by someone else a moment ago. Other errors end the run.
      const state = await queue.getJobState(id);
      const message = patched ? `${messageOf(error)} The data of job ${id} was already changed.` : messageOf(error);
      if (state === 'failed') throw new RedriveError('queue-failed', message, { cause: error });
      return skip(id, 'retry', message);
    }
    if (pending.size === 0) lastProgress = Date.now();
    pending.add(id);
    result.redriven++;
    options.onEvent?.({ type: 'redriven', id });
  };

  const check = async (): Promise<void> => {
    const ids = [...pending];
    const states = await Promise.all(ids.map((id) => queue.getJobState(id)));
    for (const [i, id] of ids.entries()) {
      const state = states[i];
      if (state !== 'completed' && state !== 'failed' && state !== 'unknown') continue;
      if (state === 'failed') {
        const job = await queue.getJob(id);
        const reason = job ? reasonOf(job) : '';
        result.failedAgain.push({ id, reason });
        options.onEvent?.({ type: 'failed', id, reason });
        if (result.failedAgain.length >= maxFailures) result.stopped ??= 'max-failures';
      } else {
        const type = state === 'completed' ? 'completed' : 'gone';
        result[type]++;
        window = Math.min(window + 1, inFlight);
        options.onEvent?.({ type, id });
      }
      pending.delete(id);
      lastProgress = Date.now();
    }
  };

  try {
    while (true) {
      while (!result.stopped && !signal?.aborted && next < plan.jobs.length && pending.size < window) {
        const wait = nextSendAt - Date.now();
        if (wait > 0) break;
        const before = result.redriven;
        await send(plan.jobs[next]!);
        next++;
        if (result.redriven > before) nextSendAt = Date.now() + interval;
      }
      if (signal?.aborted) {
        if (next < plan.jobs.length || pending.size > 0) result.stopped ??= 'aborted';
        break;
      }
      const done = Boolean(result.stopped) || next >= plan.jobs.length;
      if (done && pending.size === 0) break;
      const pause = Math.max(POLL, pending.size * 5);
      await sleep(pending.size === 0 ? Math.max(1, nextSendAt - Date.now()) : pause, signal);
      if (pending.size === 0) continue;
      await check();
      if (pending.size > 0 && Date.now() - lastProgress >= timeout) {
        result.stopped ??= 'timeout';
        break;
      }
    }
  } catch (error) {
    finish();
    if (error instanceof RedriveError) throw new RedriveError(error.code, error.message, { cause: error.cause, result });
    throw new RedriveError('queue-failed', messageOf(error), { cause: error, result });
  }
  finish();
  return result;

  function finish(): void {
    result.pending = [...pending];
    result.notStarted = plan.jobs.length - next;
  }
}

function snapshot(id: string, job: RedriveJob): JobSnapshot {
  return {
    id,
    name: job.name,
    data: toJson(job.data),
    opts: toJson(job.opts),
    timestamp: job.timestamp ?? null,
    failedReason: reasonOf(job),
    finishedOn: job.finishedOn ?? null,
    attemptsMade: job.attemptsMade ?? null,
    stacktrace: job.stacktrace ?? []
  };
}

function atLeast(value: number, minimum: number, option: string): number {
  if (!(value >= minimum)) throw new RedriveError('invalid-option', `${option} must be ${minimum} or more.`);
  return value;
}

function sleep(ms: number, signal: AbortSignal | undefined): Promise<void> {
  return new Promise((resolve) => {
    const end = () => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', end);
      resolve();
    };
    const timer = setTimeout(end, ms);
    signal?.addEventListener('abort', end, { once: true });
  });
}
