import { createRequire } from 'node:module';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startPostgres } from './postgres.js';

const require = createRequire(import.meta.url);

export interface Server {
  /** BullMQ, version 5 or 6. */
  bullmq: any;
  url: string;
  /** Options for a queue or a worker, and the extra arguments that BullMQ needs after them. */
  options: { connection: object };
  extra: unknown[];
  /** More options for a worker. */
  worker: object;
  /** A folder in which `require('bullmq')` finds this version. */
  cwd: string;
  stop: () => Promise<void>;
}

/**
 * BullMQ 6 on a small PostgreSQL inside this process is always there. With TEST_REDIS_URL, the same tests also run on
 * that Redis server, with BullMQ 6 and 5.
 */
export const servers: { name: string; start: () => Promise<Server> }[] = [
  { name: 'BullMQ 6 on PostgreSQL', start: postgres },
  ...(process.env.TEST_REDIS_URL
    ? [
        { name: 'BullMQ 6 on Redis', start: async () => redis(process.env.TEST_REDIS_URL!, 'bullmq') },
        { name: 'BullMQ 5 on Redis', start: async () => redis(process.env.TEST_REDIS_URL!, 'bullmq5') }
      ]
    : [])
];

async function postgres(): Promise<Server> {
  const bullmq = require('bullmq');
  const { db, url, stop } = await startPostgres();
  // All connections share one session here, so the schema is set once for all of them.
  await db.exec('SET search_path TO bullmq, public');
  const options = { connection: { connectionString: url, max: 3, migrate: true } };
  const setup = new bullmq.Queue('setup', options, bullmq.createPostgresBackend);
  await setup.waitUntilReady();
  await setup.close();
  const { cwd, remove } = folder('bullmq');
  return {
    bullmq,
    url,
    options,
    extra: [bullmq.createPostgresBackend],
    // Notifications do not reach a worker here, so it must look for new jobs often.
    worker: { drainDelay: 0.1 },
    cwd,
    stop: async () => {
      remove();
      await stop();
    }
  };
}

function redis(url: string, name: string): Server {
  const { hostname, port } = new URL(url);
  const connection = { host: hostname, port: Number(port || 6379), maxRetriesPerRequest: null };
  const { cwd, remove } = folder(name);
  return { bullmq: require(name), url, options: { connection }, extra: [], worker: {}, cwd, stop: async () => remove() };
}

function folder(name: string): { cwd: string; remove: () => void } {
  const cwd = mkdtempSync(join(tmpdir(), 'bullmq-redrive-'));
  const target = join(cwd, 'node_modules', 'bullmq');
  mkdirSync(target, { recursive: true });
  const { version } = require(`${name}/package.json`);
  writeFileSync(join(target, 'package.json'), JSON.stringify({ name: 'bullmq', version, main: 'index.js' }));
  writeFileSync(join(target, 'index.js'), `module.exports = require(${JSON.stringify(require.resolve(name))});`);
  return { cwd, remove: () => rmSync(cwd, { recursive: true, force: true }) };
}
