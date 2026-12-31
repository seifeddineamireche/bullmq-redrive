import { appendFileSync, openSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { openQueue, UserError } from './connect.js';
import { messageOf, RedriveError } from './error.js';
import { failedJobs, planRedrive } from './plan.js';
import { groupFailures } from './groups.js';
import { redrive } from './redrive.js';
import type { FailureGroup, JobSnapshot, Patch, Plan, PlanOptions, RedriveOptions, RedriveResult } from './types.js';

export interface Terminal {
  env: Record<string, string | undefined>;
  cwd: string;
  out: (text: string) => void;
  err: (text: string) => void;
  signal: AbortSignal;
}

const HELP = `Find out why BullMQ jobs failed, and run them again a few at a time.

  bullmq-redrive list <queue>             Show the failed jobs, grouped by error
  bullmq-redrive run <queue> <filters>    Run failed jobs again. A dry run, unless you add --yes

Filters of "run" (a job must fit all of them)
  --group <id>          A group of "list". Can be repeated
  --error <text>        Text in the error, or a pattern such as "/time(d )?out/i"
  --name <name>         Job name. Can be repeated
  --id <id>             Job id. Can be repeated
  --since <time>        Failed since then: 2h, 30m, 1d or a date such as 2026-12-29T10:00Z
  --until <time>        Failed until then
  --limit <n>           At most this many jobs, those that failed first
  --all                 Every failed job
  --flows               Also take jobs of flows (see the README first)

How "run" works
  --yes                 Really do it
  --patch <file>        A module whose default export changes the data of a job: (data, job) => newData
  --restore <log>       Give the failed jobs of a log their old data back. --patch then changes that data
  --max-failures <n>    Stop when this many jobs failed again (default 3)
  --in-flight <n>       Jobs waiting or running at one time, at most (default 10). It starts with 1
  --rate <n>            At most this many jobs per second
  --timeout <time>      Stop when no job finishes for this long (default 60s)
  --reset-attempts      Give the jobs all their attempts again, not just one
  --log <file>          Where to keep the jobs as they were (default redrive-<queue>-<time>.jsonl)
  --no-log              Do not keep them

Connection
  --url <url>           redis://, rediss:// or postgres://. Better in REDIS_URL, where other users cannot see it
  --prefix <prefix>     The prefix of the queue, if your project sets one

  --json                Print JSON
  --help, --version

Exit code: 0 all went well, 1 error, 2 stopped early or some jobs did not succeed.`;

const OPTIONS = {
  group: { type: 'string', multiple: true },
  error: { type: 'string' },
  name: { type: 'string', multiple: true },
  id: { type: 'string', multiple: true },
  since: { type: 'string' },
  until: { type: 'string' },
  limit: { type: 'string' },
  all: { type: 'boolean' },
  flows: { type: 'boolean' },
  yes: { type: 'boolean' },
  patch: { type: 'string' },
  restore: { type: 'string' },
  'max-failures': { type: 'string' },
  'in-flight': { type: 'string' },
  rate: { type: 'string' },
  timeout: { type: 'string' },
  'reset-attempts': { type: 'boolean' },
  log: { type: 'string' },
  'no-log': { type: 'boolean' },
  url: { type: 'string' },
  prefix: { type: 'string' },
  json: { type: 'boolean' },
  help: { type: 'boolean', short: 'h' },
  version: { type: 'boolean', short: 'v' }
} as const;

/** How often a long run says how far it is, in milliseconds. */
const PROGRESS = 10_000;

const LIST_OPTIONS = new Set(['url', 'prefix', 'json']);

export async function run(args: string[], terminal: Terminal): Promise<number> {
  try {
    return await command(args, terminal);
  } catch (error) {
    if (error instanceof RedriveError) {
      if (error.result) terminal.err(summary(error.result));
      terminal.err(`Error: ${clean(error.message)}`);
    } else if (error instanceof UserError) {
      terminal.err(`Error: ${clean(error.message)}`);
    } else {
      terminal.err(clean(error instanceof Error && error.stack ? error.stack : String(error), true));
    }
    return 1;
  }
}

async function command(args: string[], terminal: Terminal): Promise<number> {
  const { values, positionals } = parse(args);
  if (values.version) {
    terminal.out(JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')).version);
    return 0;
  }
  if (values.help || positionals.length === 0) {
    terminal.out(HELP);
    return 0;
  }
  const [action, name, ...rest] = positionals;
  if (action !== 'list' && action !== 'run') throw new UserError(`Unknown command "${action}". Use "list" or "run".`);
  if (!name) throw new UserError(`Which queue? For example: bullmq-redrive ${action} emails`);
  if (rest.length > 0) throw new UserError(`One queue at a time. "${rest[0]}" is too much.`);
  const url = values.url ?? terminal.env.REDIS_URL;
  if (!url) throw new UserError('Which server? Set REDIS_URL, or use --url redis://localhost:6379');
  const connection = { name, url, prefix: values.prefix, cwd: terminal.cwd };

  if (action === 'list') {
    const wrong = Object.keys(values).find((option) => !LIST_OPTIONS.has(option));
    if (wrong) throw new UserError(`"list" has no option --${wrong}.`);
    const { queue, close } = await openQueue({ ...connection, resetAttempts: false });
    try {
      const jobs = [];
      // Only what the groups need is kept, so that large jobs do not fill the memory.
      for await (const { id, name: job, failedReason, finishedOn } of failedJobs(queue)) {
        jobs.push({ id, name: job, failedReason, finishedOn });
      }
      const groups = groupFailures(jobs);
      if (values.json) terminal.out(JSON.stringify({ queue: name, failed: jobs.length, groups }, null, 2));
      else if (jobs.length === 0) terminal.out(nothing(name, values.prefix));
      else {
        terminal.out(`${count(jobs.length, 'failed job')} in "${clean(name)}"\n\n${table(groups)}`);
        terminal.out(`\nNext: bullmq-redrive run ${name} --group ${groups[0]!.id}`);
      }
      return 0;
    } finally {
      await close();
    }
  }

  const select: PlanOptions = {
    ...(values.error !== undefined && { error: errorFilter(values.error) }),
    ...(values.group && { group: values.group }),
    ...(values.name && { name: values.name }),
    ...(values.id && { id: values.id }),
    ...(values.since !== undefined && { since: moment(values.since, '--since') }),
    ...(values.until !== undefined && { until: moment(values.until, '--until') })
  };
  if (Object.keys(select).length === 0 && !values.all && values.restore === undefined) {
    throw new UserError('Which jobs? Use --group, --error, --name, --id, --since or --until, or --all for every job.');
  }
  if (values.limit !== undefined) select.limit = whole(values.limit, '--limit');
  if (values.flows) select.includeFlows = true;
  if (values.patch !== undefined) select.patch = await loadPatch(resolve(terminal.cwd, values.patch));
  const old = values.restore === undefined ? undefined : readLog(resolve(terminal.cwd, values.restore));
  if (old) {
    const { patch } = select;
    // Ids such as "1" exist in every queue, so the name and the time when the job was added must be the same too.
    select.where = (job) => {
      const before = old.get(job.id!);
      return before !== undefined && before.name === job.name && before.timestamp === (job.timestamp ?? null);
    };
    select.patch = (_, job) => {
      const data = structuredClone(old.get(job.id)!.data);
      return patch ? patch(data, job) : data;
    };
  }
  if (values.log !== undefined && values['no-log']) throw new UserError('Use --log or --no-log, not both.');
  const options: RedriveOptions = {
    maxFailures: whole(values['max-failures'] ?? '3', '--max-failures'),
    inFlight: whole(values['in-flight'] ?? '10', '--in-flight'),
    timeout: duration(values.timeout ?? '60s', '--timeout'),
    resetAttempts: values['reset-attempts'] ?? false,
    signal: terminal.signal,
    ...(values.rate !== undefined && { rate: positive(values.rate, '--rate') })
  };

  const { queue, workers, close } = await openQueue({ ...connection, resetAttempts: options.resetAttempts! });
  try {
    const plan = await planRedrive(queue, select);
    const show = values.json ? () => {} : terminal.out;
    show(plan.scanned === 0 ? nothing(name, values.prefix) : describePlan(plan, old && !values.patch ? 'log' : 'patch'));
    if (old && plan.jobs.length < old.size) {
      show(`\nThe log holds ${count(old.size, 'job')}. Those that are not chosen stay as they are.`);
    }
    if (workers === 0 && plan.jobs.length > 0) {
      terminal.err('Warning: no worker of this queue seems to be connected, so the jobs would wait.');
    }
    if (!values.yes || plan.jobs.length === 0) {
      if (values.json) terminal.out(JSON.stringify({ dryRun: !values.yes, plan: printable(plan) }, null, 2));
      else if (plan.jobs.length > 0) {
        show(`\nThis was a dry run: nothing has changed. Add --yes to run ${count(plan.jobs.length, 'job')} again.`);
      }
      return 0;
    }

    const file = values['no-log'] ? undefined : openLog(terminal.cwd, values.log ?? logName(name));
    if (file) terminal.err(`The jobs as they are now are kept in ${file.path}. It holds their data, so keep it safe.`);
    const failures = new Set<string>();
    let ended = 0;
    let nextReport = Date.now() + PROGRESS;
    const result = await redrive(queue, plan, {
      ...options,
      ...(file && { backup: (job) => file.write({ event: 'before', job }) }),
      onEvent: (event) => {
        file?.write({ event: event.type, ...event, type: undefined });
        if (event.type !== 'redriven') ended++;
        if (Date.now() >= nextReport) {
          terminal.err(`${number(ended)} of ${count(plan.jobs.length, 'job')} done.`);
          nextReport = Date.now() + PROGRESS;
        }
        if (event.type === 'failed') {
          // The same error again and again says nothing new.
          if (!failures.has(event.reason)) terminal.err(`Job ${clean(event.id)} failed again: ${clean(event.reason)}`);
          failures.add(event.reason);
        } else if (event.type === 'skipped') {
          terminal.err(`Job ${clean(event.id)} was skipped: ${clean(event.message)}`);
        }
      }
    });
    if (values.json) terminal.out(JSON.stringify({ dryRun: false, plan: printable(plan), result }, null, 2));
    else terminal.out(`\n${summary(result)}`);
    return result.stopped || result.failedAgain.length > 0 || result.skipped.length > 0 ? 2 : 0;
  } finally {
    await close();
  }
}

function parse(args: string[]) {
  try {
    return parseArgs({ args, options: OPTIONS, allowPositionals: true });
  } catch (error) {
    throw new UserError(`${messageOf(error)}\nSee bullmq-redrive --help.`);
  }
}

function errorFilter(text: string): string | RegExp {
  if (text === '') throw new UserError('--error must not be empty.');
  const pattern = /^\/(.+)\/([a-z]*)$/s.exec(text);
  if (!pattern) return text;
  try {
    return new RegExp(pattern[1]!, pattern[2]);
  } catch (error) {
    throw new UserError(`--error: ${messageOf(error)}`);
  }
}

const UNITS: Record<string, number> = { ms: 1, s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 };

export function duration(text: string, option: string): number {
  const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(text);
  const value = match ? Number(match[1]) * UNITS[match[2]!]! : 0;
  if (!(value > 0)) throw new UserError(`${option}: "${text}" is not a time such as 30s, 5m or 2h.`);
  return value;
}

function moment(text: string, option: string): number {
  if (/^\d+(?:\.\d+)?(?:ms|s|m|h|d)$/.test(text)) return Date.now() - duration(text, option);
  const at = /^\d{4}-\d{2}-\d{2}/.test(text) ? Date.parse(text) : NaN;
  if (Number.isNaN(at)) throw new UserError(`${option}: "${text}" is not a time such as 2h or 2026-12-29T10:00Z.`);
  return at;
}

function whole(text: string, option: string): number {
  const value = Number(text);
  if (!/^\d+$/.test(text) || value < 1) throw new UserError(`${option}: "${text}" is not a whole number from 1 up.`);
  return value;
}

function positive(text: string, option: string): number {
  const value = Number(text);
  if (!(value > 0) || value === Infinity) throw new UserError(`${option}: "${text}" is not a number above 0.`);
  return value;
}

async function loadPatch(path: string): Promise<Patch> {
  let module: { default?: unknown };
  try {
    module = await import(pathToFileURL(path).href);
  } catch (error) {
    throw new UserError(`Cannot load the patch ${path}: ${messageOf(error)}`);
  }
  if (typeof module.default !== 'function') {
    throw new UserError(`The patch ${path} must export a function: export default (data, job) => newData`);
  }
  return module.default as Patch;
}

/** The jobs of a log, as they were before that run. */
function readLog(path: string): Map<string, JobSnapshot> {
  let lines: string[];
  try {
    lines = readFileSync(path, 'utf8').split('\n');
  } catch (error) {
    throw new UserError(`Cannot read the log: ${messageOf(error)}`);
  }
  const jobs = new Map<string, JobSnapshot>();
  for (const [i, line] of lines.entries()) {
    if (line.trim() === '') continue;
    let entry: { event?: string; job?: JobSnapshot } | null;
    try {
      entry = JSON.parse(line);
    } catch {
      // The end can be missing after a crash. That job was not touched yet: its line is written first.
      if (i === lines.length - 1) break;
      throw new UserError(`${path} is not a log of bullmq-redrive: line ${i + 1} is not JSON.`);
    }
    if (entry?.event === 'before' && entry.job) jobs.set(entry.job.id, entry.job);
  }
  if (jobs.size === 0) throw new UserError(`${path} holds no jobs. Is it a log of "bullmq-redrive run --yes"?`);
  return jobs;
}

function logName(queue: string): string {
  const time = new Date().toISOString().replace(/[-:]/g, '').replace('T', '-').slice(0, 15);
  return `redrive-${queue.replace(/[^\p{L}\p{N}._-]/gu, '_')}-${time}.jsonl`;
}

function openLog(cwd: string, name: string): { path: string; write: (line: object) => void } {
  const path = resolve(cwd, name);
  let file: number;
  try {
    // Never overwrites a file. Only the current user can read it (on Windows, the folder decides).
    file = openSync(path, 'ax', 0o600);
  } catch (error) {
    throw new UserError(`Cannot create the log: ${messageOf(error)}`);
  }
  return {
    path,
    write: (line) => appendFileSync(file, `${JSON.stringify({ at: new Date().toISOString(), ...line })}\n`)
  };
}

function nothing(queue: string, prefix: string | undefined): string {
  const hint = prefix === undefined ? ' If your project sets a prefix for its queues, use --prefix.' : '';
  return `No failed jobs in "${clean(queue)}".${hint}`;
}

function describePlan(plan: Plan, by: 'patch' | 'log'): string {
  const lines = [
    `${count(plan.scanned, 'failed job')} in "${clean(plan.queue)}", ${number(plan.jobs.length)} chosen`,
    ''
  ];
  if (plan.groups.length > 0) lines.push(table(plan.groups));
  if (plan.flowJobs > 0) {
    lines.push('', `Left out, because they are part of a flow: ${count(plan.flowJobs, 'job')}. To take them too, use --flows.`);
  }
  if (plan.patch) {
    const { changed, unchanged, errors, previews } = plan.patch;
    lines.push('', `The ${by} changes ${count(changed, 'job')} and leaves ${number(unchanged)} as they are.`);
    for (const { id, changes } of previews) {
      lines.push(`  Job ${clean(id)}`);
      for (const change of changes.slice(0, 8)) {
        const before = 'before' in change ? value(change.before) : '(nothing)';
        const after = 'after' in change ? value(change.after) : '(nothing)';
        lines.push(`    ${clean(change.path) || '(all data)'}: ${before} -> ${after}`);
      }
      if (changes.length > 8) lines.push(`    and ${number(changes.length - 8)} more`);
    }
    if (errors.length > 0) {
      lines.push('', `The ${by} fails for ${count(errors.length, 'job')}, which will be skipped:`);
      for (const { id, message } of errors.slice(0, 5)) lines.push(`  Job ${clean(id)}: ${clean(message)}`);
      if (errors.length > 5) lines.push(`  and ${number(errors.length - 5)} more`);
    }
  }
  return lines.join('\n');
}

function table(groups: FailureGroup[]): string {
  const width = Math.max(...groups.map((group) => number(group.count).length));
  return groups
    .map((group) => {
      const names = Object.entries(group.names).sort((a, b) => b[1] - a[1]);
      const shown = names.slice(0, 3).map(([name, jobs]) => (names.length > 1 ? `${name} (${number(jobs)})` : name));
      if (names.length > 3) shown.push(`${names.length - 3} more`);
      const when = [group.firstFailedAt, group.lastFailedAt].map(date);
      const indent = ' '.repeat(12 + width);
      return [
        `  ${group.id}  ${number(group.count).padStart(width)}  ${clean(group.error)}`,
        `${indent}${clean(shown.join(', '))}, ${when[0] === when[1] ? when[0] : `${when[0]} to ${when[1]}`}`,
        `${indent}for example ${clean(group.sampleIds.join(', '))}`
      ].join('\n');
    })
    .join('\n');
}

export function summary(result: RedriveResult): string {
  const lines = [`${count(result.redriven, 'job')} put back in the queue:`];
  const add = (jobs: number, text: string) => jobs > 0 && lines.push(`  ${number(jobs)} ${text}`);
  add(result.completed, 'completed');
  add(result.gone, 'finished and were removed by the settings of the queue');
  add(result.failedAgain.length, 'failed again');
  add(result.pending.length, 'not finished yet');
  if (result.skipped.length > 0) lines.push(`${count(result.skipped.length, 'job')} skipped.`);
  const reasons = {
    'max-failures': 'Stopped, because too many jobs failed again.',
    timeout: 'Stopped, because no job finished in time. Is a worker running? For slow jobs, use a longer --timeout.',
    aborted: 'Stopped by you.'
  };
  if (result.stopped) lines.push(reasons[result.stopped]);
  if (result.notStarted > 0) lines.push(`${count(result.notStarted, 'job')} not touched.`);
  return lines.join('\n');
}

function printable(plan: Plan): object {
  return { ...plan, ...(plan.patch && { patch: { ...plan.patch, apply: undefined } }) };
}

function value(item: unknown): string {
  const text = JSON.stringify(item) ?? 'undefined';
  return clean(text.length > 100 ? `${text.slice(0, 99)}…` : text);
}

function date(at: number | undefined): string {
  return at === undefined ? 'unknown time' : `${new Date(at).toISOString().slice(0, 16).replace('T', ' ')} UTC`;
}

function number(n: number): string {
  return n.toLocaleString('en-US');
}

function count(n: number, noun: string): string {
  return `${number(n)} ${noun}${n === 1 ? '' : 's'}`;
}

/** Job data and errors come from outside: control characters in them could change what the terminal shows. */
function clean(text: string, keepLines = false): string {
  // eslint-disable-next-line no-control-regex
  return text.replace(keepLines ? /[\u0000-\u0009\u000b-\u001f\u007f-\u009f]/g : /[\u0000-\u001f\u007f-\u009f]/g, ' ');
}
