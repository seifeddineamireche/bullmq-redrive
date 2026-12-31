import { createHash } from 'node:crypto';
import { isIPv6 } from 'node:net';
import type { FailureGroup, RedriveJob } from './types.js';

const NO_REASON = '(no error message)';
const MAX_LENGTH = 200;
/** Only this much of an error is read: the patterns below take a long time on very long words. */
const MAX_READ = 1000;

/** The order matters: a date or an address must be replaced before the numbers in it. */
const REPLACEMENTS: [RegExp, string][] = [
  [/\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi, '<uuid>'],
  [/\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?/g, '<date>'],
  [/[^\s@<>"'`(),;:]+@[^\s@<>"'`(),;:]+\.[a-z]{2,}/gi, '<email>'],
  [/\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b/g, '<ip>'],
  // Hexadecimal ids, such as those of MongoDB: at least one digit and one letter.
  [/\b(?=[0-9a-f]*\d)(?=[0-9a-f]*[a-f])[0-9a-f]{12,}\b/gi, '<id>']
];

/** What can be an IPv6 address, with its port. The digit keeps names of C++ such as `a::b`. */
const IPV6 = /(?<![\p{L}\p{N}_:.])(?=[0-9a-f:.]*\d)[0-9a-f:.]*[0-9a-f:](?:%[\p{L}\p{N}_-]+(?::\d+)?)?(?![\p{L}\p{N}_:])/giu;

/** A number after one of these words is part of the error itself: "status code 404" is not "status code 500". */
const NUMBER = /(\b(?:(?:status|code|errno|http(?:\/\d(?:\.\d)?)?)\b[^\p{L}\p{N}]{0,3}|error ))?(?<![\p{L}\p{N}_])\d+(?:\.\d+)?(?![\p{L}\p{N}_])/giu;
const NUMBER_WITH_UNIT = /(?<![\p{L}\p{N}_])\d+(?:\.\d+)?(?=(?:ms|s|kb|mb|gb|bytes?)\b)/giu;

export function reasonOf(job: { failedReason?: string | null | undefined }): string {
  return typeof job.failedReason === 'string' && job.failedReason.trim() !== '' ? job.failedReason : NO_REASON;
}

function hideIPv6(text: string): string {
  // Node.js writes the port right after the address, as in "::1:6379".
  const isAddress = (part: string) => isIPv6(part) || isIPv6(part.replace(/:\d+$/, ''));
  if (isAddress(text)) return '<ip>';
  return text.endsWith(':') && isAddress(text.slice(0, -1)) ? '<ip>:' : text;
}

/** The first line of an error without the parts that differ from job to job. */
export function normalizeError(reason: string): string {
  let text = (reason.trim().split(/\r?\n/, 1)[0] ?? '').slice(0, MAX_READ).trim().replace(IPV6, hideIPv6);
  for (const [pattern, replacement] of REPLACEMENTS) text = text.replace(pattern, replacement);
  text = text
    .replace(NUMBER_WITH_UNIT, '<n>')
    .replace(NUMBER, (match: string, word: string | undefined) => (word ? match : '<n>'))
    .replace(/\s+/g, ' ');
  return text.length > MAX_LENGTH ? `${text.slice(0, MAX_LENGTH - 1)}…` : text;
}

export function groupId(error: string): string {
  return createHash('sha256').update(error).digest('hex').slice(0, 6);
}

/** Puts failed jobs with the same kind of error together, largest group first. */
export function groupFailures(
  jobs: Iterable<Pick<RedriveJob, 'id' | 'name' | 'failedReason' | 'finishedOn'>>
): FailureGroup[] {
  const groups = new Map<string, FailureGroup & { last: { id: string; at: number }[] }>();
  for (const job of jobs) {
    const error = normalizeError(reasonOf(job));
    let group = groups.get(error);
    if (!group) {
      group = { id: groupId(error), error, count: 0, names: Object.create(null), sampleIds: [], last: [] };
      groups.set(error, group);
    }
    group.count++;
    group.names[job.name] = (group.names[job.name] ?? 0) + 1;
    const at = job.finishedOn;
    if (typeof at === 'number') {
      if (group.firstFailedAt === undefined || at < group.firstFailedAt) group.firstFailedAt = at;
      if (group.lastFailedAt === undefined || at > group.lastFailedAt) group.lastFailedAt = at;
    }
    if (job.id !== undefined) {
      group.last.push({ id: job.id, at: at ?? 0 });
      group.last.sort((a, b) => b.at - a.at);
      group.last.length = Math.min(group.last.length, 3);
    }
  }
  return [...groups.values()]
    .map(({ last, ...group }) => ({ ...group, names: { ...group.names }, sampleIds: last.map((job) => job.id) }))
    .sort((a, b) => b.count - a.count || (b.lastFailedAt ?? 0) - (a.lastFailedAt ?? 0));
}
