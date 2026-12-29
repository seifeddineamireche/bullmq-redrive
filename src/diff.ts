import type { Change } from './types.js';

const HIDDEN = '[hidden]';
const SECRET_KEY =
  /pass(?:word|wd|phrase|code)|^pwd$|secret|token|api[-_]?key|private[-_]?key|access[-_]?key|authorization|cookie|credential|card[-_]?(?:number|no)|^(?:cvv|cvc|pin|otp|ssn|iban)$/i;

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** A copy in which the values of keys such as `password` or `apiKey` are hidden. */
export function redact(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(redact);
  if (!isObject(value)) return value;
  return Object.fromEntries(
    Object.entries(value).map(([key, item]) => [key, SECRET_KEY.test(key) ? HIDDEN : redact(item)])
  );
}

/** What JSON keeps of a value: this is what BullMQ stores. */
export function toJson(value: unknown): unknown {
  const text = JSON.stringify(value);
  return text === undefined ? undefined : JSON.parse(text);
}

/** Every value that differs. Values that look secret are hidden, but the change is still listed. */
export function diff(before: unknown, after: unknown, path = '', secret = false): Change[] {
  if (Array.isArray(before) && Array.isArray(after)) {
    const changes: Change[] = [];
    for (let i = 0; i < Math.max(before.length, after.length); i++) {
      changes.push(...entry(before, after, i, `${path}[${i}]`, secret));
    }
    return changes;
  }
  if (isObject(before) && isObject(after)) {
    const keys = new Set([...Object.keys(before), ...Object.keys(after)]);
    return [...keys].flatMap((key) =>
      entry(before, after, key, path ? `${path}.${key}` : key, secret || SECRET_KEY.test(key))
    );
  }
  if (Object.is(before, after)) return [];
  return [{ path, before: secret ? HIDDEN : redact(before), after: secret ? HIDDEN : redact(after) }];
}

function entry(before: object, after: object, key: string | number, path: string, secret: boolean): Change[] {
  const hadIt = Object.hasOwn(before, key);
  const hasIt = Object.hasOwn(after, key);
  const old = (before as Record<string | number, unknown>)[key];
  const now = (after as Record<string | number, unknown>)[key];
  if (hadIt && hasIt) return diff(old, now, path, secret);
  const shown = (value: unknown) => (secret ? HIDDEN : redact(value));
  return [hadIt ? { path, before: shown(old) } : { path, after: shown(now) }];
}
