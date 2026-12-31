import { diff, toJson } from './diff.js';
import { messageOf, RedriveError } from './error.js';
import { groupFailures, groupId, normalizeError, reasonOf } from './groups.js';
import type { Patch, Plan, PlannedJob, PlanOptions, RedriveJob, RedriveQueue, SelectOptions } from './types.js';

const PAGE = 500;
const PREVIEWS = 3;

/** Reads every failed job of a queue, the one that failed first comes first. */
export async function* failedJobs(queue: RedriveQueue): AsyncGenerator<RedriveJob> {
  const seen = new Set<string>();
  for (let start = 0; ; start += PAGE) {
    // Oldest first, so that jobs that fail in the meantime come at the end and move nothing.
    const page = await queue.getJobs('failed', start, start + PAGE - 1, true);
    for (const job of page) {
      if (job?.id === undefined || seen.has(job.id)) continue;
      seen.add(job.id);
      yield job;
    }
    if (page.length < PAGE) return;
  }
}

/** Chooses the failed jobs to redrive and tries the patch on them. Reads only, changes nothing. */
export async function planRedrive(queue: RedriveQueue, options: PlanOptions = {}): Promise<Plan> {
  const matches = matcher(options);
  const limit = options.limit ?? Infinity;
  if (!(limit > 0)) throw new RedriveError('invalid-option', 'limit must be greater than 0.');

  let scanned = 0;
  let flowJobs = 0;
  const found: Found[] = [];
  for await (const job of failedJobs(queue)) {
    scanned++;
    if (!matches(job)) continue;
    if (!options.includeFlows && isFlowJob(job)) {
      flowJobs++;
      continue;
    }
    const planned: PlannedJob = {
      id: job.id!,
      name: job.name,
      failedReason: reasonOf(job),
      finishedOn: job.finishedOn ?? null
    };
    const parentId = parentIdOf(job, queue.name);
    found.push({ job: planned, parentId, at: planned.finishedOn ?? 0, ...(options.patch && { patch: tryPatch(options.patch, job) }) });
  }

  const chosen = childrenFirst(found.sort((a, b) => a.at - b.at).slice(0, limit));
  const jobs = chosen.map((item) => item.job);
  const plan: Plan = { queue: queue.name, scanned, jobs, groups: groupFailures(jobs), flowJobs };
  if (options.patch) {
    plan.patch = { apply: options.patch, changed: 0, unchanged: 0, errors: [], previews: [] };
    for (const { job, patch } of chosen) {
      if (patch!.error !== undefined) plan.patch.errors.push({ id: job.id, message: patch!.error });
      else if (patch!.changes.length === 0) plan.patch.unchanged++;
      else {
        plan.patch.changed++;
        if (plan.patch.previews.length < PREVIEWS) plan.patch.previews.push({ id: job.id, changes: patch!.changes });
      }
    }
  }
  return plan;
}

type Found = { job: PlannedJob; parentId: string | undefined; at: number; patch?: Tried };

/**
 * A parent that runs before its child fails again. It can come first in time: both can fail in the same millisecond, and a
 * child that someone retried failed after its parent.
 */
function childrenFirst(found: Found[]): Found[] {
  const children = new Map<string, Found[]>();
  for (const item of found) {
    if (item.parentId === undefined) continue;
    const siblings = children.get(item.parentId);
    if (siblings) siblings.push(item);
    else children.set(item.parentId, [item]);
  }
  if (children.size === 0) return found;
  const ordered = new Set<Found>();
  const visit = (item: Found, above: Set<Found>): void => {
    if (ordered.has(item) || above.has(item)) return;
    above.add(item);
    for (const child of children.get(item.job.id) ?? []) visit(child, above);
    ordered.add(item);
  };
  for (const item of found) visit(item, new Set());
  return [...ordered];
}

/** The id of the parent, when it is in the same queue. A parent key looks like `bull:emails:12`. */
function parentIdOf(job: RedriveJob, queue: string): string | undefined {
  const at = job.parentKey?.indexOf(`:${queue}:`) ?? -1;
  return at === -1 ? undefined : job.parentKey!.slice(at + queue.length + 2);
}

type Tried = { changes: ReturnType<typeof diff>; error?: string };

function tryPatch(patch: Patch, job: RedriveJob): Tried {
  try {
    return { changes: diff(toJson(job.data), applyPatch(patch, job)) };
  } catch (error) {
    return { changes: [], error: messageOf(error) };
  }
}

/** The new data of a job, as BullMQ will store it. The job itself does not change. */
export function applyPatch(patch: Patch, job: RedriveJob): unknown {
  const returned = patch(toJson(job.data), { id: job.id!, name: job.name, failedReason: reasonOf(job) });
  if (returned instanceof Promise) {
    returned.catch(() => {});
    throw new TypeError('The patch returned a promise. It must return the new data itself.');
  }
  const data = toJson(returned);
  if (data === undefined) throw new TypeError('The patch returned nothing. It must return the new data.');
  return data;
}

/** A child of a flow, or a parent that failed because one of its children failed. */
function isFlowJob(job: RedriveJob): boolean {
  return Boolean(job.parentKey) || /^child \S.* failed$/.test(job.failedReason ?? '');
}

function matcher(options: SelectOptions): (job: RedriveJob) => boolean {
  const { error, where } = options;
  const groups = list(options.group);
  const names = list(options.name);
  const ids = list(options.id);
  const since = time(options.since, 'since');
  const until = time(options.until, 'until');
  if (error === '') throw new RedriveError('invalid-option', 'error must not be empty.');
  // A pattern with the g or y flag remembers its last position, which would skip jobs.
  const pattern = error instanceof RegExp ? new RegExp(error.source, error.flags.replace(/[gy]/g, '')) : undefined;
  const text = typeof error === 'string' ? error.toLowerCase() : undefined;

  return (job) => {
    const reason = reasonOf(job);
    if (pattern && !pattern.test(reason)) return false;
    if (text !== undefined && !reason.toLowerCase().includes(text)) return false;
    if (groups && !groups.includes(groupId(normalizeError(reason)))) return false;
    if (names && !names.includes(job.name)) return false;
    if (ids && !ids.includes(job.id!)) return false;
    if (since !== undefined && !(typeof job.finishedOn === 'number' && job.finishedOn >= since)) return false;
    if (until !== undefined && !(typeof job.finishedOn === 'number' && job.finishedOn <= until)) return false;
    return !where || where(job);
  };
}

function list(value: string | string[] | undefined): string[] | undefined {
  return value === undefined ? undefined : Array.isArray(value) ? value : [value];
}

function time(value: Date | number | undefined, option: string): number | undefined {
  if (value === undefined) return undefined;
  const at = Number(value);
  if (Number.isNaN(at)) throw new RedriveError('invalid-option', `${option} is not a valid date.`);
  return at;
}
