import { createRequire } from 'node:module';
import { join } from 'node:path';
import { messageOf } from './error.js';
import type { RedriveQueue } from './types.js';

const READY_TIMEOUT = 10_000;
const MAX_CONNECTION_ERRORS = 3;

/** A mistake or a problem that the person at the terminal can solve: shown without a stack trace. */
export class UserError extends Error {}

export interface OpenQueue {
  queue: RedriveQueue;
  /** Connected workers, or undefined when the server does not tell. */
  workers: number | undefined;
  close(): Promise<void>;
}

export type Connection =
  | { kind: 'postgres'; connection: { connectionString: string } }
  | {
      kind: 'redis';
      connection: { host: string; port: number; username?: string; password?: string; db?: number; tls?: object };
    };

export function parseUrl(text: string): Connection {
  let url: URL;
  try {
    url = new URL(text);
  } catch {
    // The text is not repeated, because it can hold a password.
    throw new UserError('The connection URL is not valid. It looks like redis://user:password@host:6379/0.');
  }
  if (url.protocol === 'postgres:' || url.protocol === 'postgresql:') {
    return { kind: 'postgres', connection: { connectionString: text } };
  }
  if (url.protocol !== 'redis:' && url.protocol !== 'rediss:') {
    throw new UserError(`The connection URL must start with redis://, rediss:// or postgres://, not ${url.protocol}//.`);
  }
  const db = url.pathname.replace(/^\//, '');
  if (!/^\d*$/.test(db)) throw new UserError(`"${db}" in the connection URL is not a Redis database number.`);
  return {
    kind: 'redis',
    connection: {
      host: url.hostname.replace(/^\[|\]$/g, '') || '127.0.0.1',
      port: url.port ? Number(url.port) : 6379,
      ...(url.username && { username: decodeURIComponent(url.username) }),
      ...(url.password && { password: decodeURIComponent(url.password) }),
      ...(db && { db: Number(db) }),
      ...(url.protocol === 'rediss:' && { tls: {} })
    }
  };
}

/** BullMQ of the project comes first: its major version must be the one that filled the queue. */
function loadBullmq(cwd: string): { bullmq: any; version: string } {
  for (const from of [join(cwd, 'noop.js'), import.meta.url]) {
    const require = createRequire(from);
    let version: string;
    try {
      version = require('bullmq/package.json').version;
    } catch {
      continue;
    }
    return { bullmq: require('bullmq'), version };
  }
  throw new UserError('BullMQ was not found. Run this in the folder of your project, or install it: npm install bullmq');
}

export function atLeastVersion(version: string, major: number, minor: number): boolean {
  const [a = 0, b = 0] = version.split('.').map(Number);
  return a > major || (a === major && b >= minor);
}

/** Refuses a queue of another major version, because the way in which BullMQ stores jobs can differ. */
export function checkVersion(queueVersion: string | null | undefined, installed: string): void {
  if (!queueVersion) return;
  const match = /^(.+):(\d+)\./.exec(queueVersion);
  if (!match) return;
  if (match[1] !== 'bullmq') {
    throw new UserError(`This queue belongs to ${match[1]}. Only the open source BullMQ is supported.`);
  }
  if (match[2] !== installed.split('.')[0]) {
    throw new UserError(
      `This queue was last used by BullMQ ${queueVersion.slice(7)}, but the BullMQ found here is ${installed}. ` +
        `Run this in the folder of the project that uses the queue, or install the same version there: ` +
        `npm install bullmq@${match[2]}`
    );
  }
}

export async function openQueue(options: {
  name: string;
  url: string;
  prefix: string | undefined;
  cwd: string;
  resetAttempts: boolean;
}): Promise<OpenQueue> {
  const target = parseUrl(options.url);
  const { bullmq, version } = loadBullmq(options.cwd);
  // Older versions always write their settings in a queue that they open, also when it is only read.
  if (!atLeastVersion(version, 5, 21)) {
    throw new UserError(`BullMQ 5.21 or later is needed, but the BullMQ found here is ${version}.`);
  }
  if (options.resetAttempts && !atLeastVersion(version, 5, 66)) {
    throw new UserError(`--reset-attempts needs BullMQ 5.66 or later, but the BullMQ found here is ${version}.`);
  }
  const common = {
    ...(options.prefix !== undefined && { prefix: options.prefix }),
    // Reading a queue must not change it: without this, BullMQ writes its version and settings in the queue.
    skipMetasUpdate: true
  };

  let lastError: unknown;
  let queue: any;
  if (target.kind === 'postgres') {
    if (!bullmq.createPostgresBackend) {
      throw new UserError(`PostgreSQL needs BullMQ 6 or later, but the BullMQ found here is ${version}.`);
    }
    queue = new bullmq.Queue(options.name, { ...common, connection: target.connection }, bullmq.createPostgresBackend);
  } else {
    const retryStrategy = (times: number) => (times > 5 ? null : times * 200);
    const connection = { ...target.connection, connectTimeout: 5000, retryStrategy };
    queue = new bullmq.Queue(options.name, { ...common, connection });
  }
  let errors = 0;
  let giveUp: (error: unknown) => void;
  const refused = new Promise<never>((_, reject) => {
    giveUp = reject;
  });
  refused.catch(() => {});
  queue.on('error', (error: unknown) => {
    lastError = error;
    if (++errors >= MAX_CONNECTION_ERRORS) giveUp(error);
  });

  let closing: Promise<void> | undefined;
  const close = (): Promise<void> => {
    closing ??= Promise.race([Promise.resolve(queue.close()).catch(() => {}), wait(2000)]).then(() => {});
    return closing;
  };

  try {
    await Promise.race([
      queue.waitUntilReady(),
      refused,
      wait(READY_TIMEOUT).then(() => {
        throw lastError ?? new Error('no answer');
      })
    ]);
    checkVersion(await queue.getVersion(), version);
  } catch (error) {
    await close();
    if (error instanceof UserError) throw error;
    throw new UserError(`Cannot open the queue: ${describe(lastError ?? error)}`);
  }

  let workers: number | undefined;
  try {
    workers = (await queue.getWorkers()).length;
  } catch {
    // Some hosted Redis servers do not allow the CLIENT command.
  }
  return { queue, workers, close };
}

/** Node.js gives an error without a message when several addresses of a host refuse the connection. */
function describe(error: unknown): string {
  if (error instanceof AggregateError && !error.message) return error.errors.map(messageOf).join(', ');
  return messageOf(error);
}

function wait(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms).unref();
  });
}
