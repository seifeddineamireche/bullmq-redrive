import { createRequire } from 'node:module';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Redis } from 'ioredis';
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
  /** A folder with the other major version of BullMQ. */
  otherCwd: string;
  version: string;
  /** Everything that the server holds of a queue. */
  contents: (queueName: string) => Promise<string[]>;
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
  const { cwd, remove, version } = folder('bullmq');
  const other = folder('bullmq5');
  return {
    bullmq,
    url,
    version,
    otherCwd: other.cwd,
    contents: async (queueName) => {
      const { rows: tables } = await db.query<{ tablename: string }>(
        `SELECT tablename FROM pg_tables WHERE schemaname = 'bullmq' ORDER BY tablename`
      );
      const found: string[] = [];
      for (const { tablename } of tables) {
        const { rows } = await db.query<{ row: string }>(`SELECT t::text AS row FROM bullmq."${tablename}" t ORDER BY 1`);
        found.push(...rows.filter(({ row }) => row.includes(queueName)).map(({ row }) => `${tablename} ${row}`));
      }
      return found;
    },
    options,
    extra: [bullmq.createPostgresBackend],
    // Notifications do not reach a worker here, so it must look for new jobs often.
    worker: { drainDelay: 0.1 },
    cwd,
    stop: async () => {
      remove();
      other.remove();
      await stop();
    }
  };
}

function redis(url: string, name: 'bullmq' | 'bullmq5'): Server {
  const { hostname, port } = new URL(url);
  const connection = { host: hostname, port: Number(port || 6379), maxRetriesPerRequest: null };
  const { cwd, remove, version } = folder(name);
  const other = folder(name === 'bullmq' ? 'bullmq5' : 'bullmq');
  const client = new Redis(connection);
  return {
    bullmq: require(name),
    url,
    options: { connection },
    extra: [],
    worker: {},
    cwd,
    otherCwd: other.cwd,
    version,
    contents: async (queueName) => {
      // Workers set this key again and again. It expires by itself.
      const keys = (await client.keys(`bull:${queueName}:*`)).filter((key) => !key.endsWith(':stalled-check')).sort();
      return Promise.all(keys.map(async (key) => `${key} ${(await client.dumpBuffer(key))?.toString('base64')}`));
    },
    stop: async () => {
      remove();
      other.remove();
      client.disconnect();
    }
  };
}

function folder(name: string): { cwd: string; remove: () => void; version: string } {
  const cwd = mkdtempSync(join(tmpdir(), 'bullmq-redrive-'));
  const target = join(cwd, 'node_modules', 'bullmq');
  mkdirSync(target, { recursive: true });
  const { version } = require(`${name}/package.json`);
  writeFileSync(join(target, 'package.json'), JSON.stringify({ name: 'bullmq', version, main: 'index.js' }));
  writeFileSync(join(target, 'index.js'), `module.exports = require(${JSON.stringify(require.resolve(name))});`);
  return { cwd, version, remove: () => rmSync(cwd, { recursive: true, force: true }) };
}
