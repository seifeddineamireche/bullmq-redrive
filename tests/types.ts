import { createPostgresBackend, Queue } from 'bullmq';
import { Queue as Queue5 } from 'bullmq5';
import { planRedrive, redrive } from '../src/index.js';

/** Never runs: it only checks that the queues of BullMQ 5 and 6 fit the types of this package. */
export async function check(): Promise<void> {
  type Data = { to: string };
  const connection = { host: 'localhost' };
  const plain = new Queue('mail', { connection });
  const typed = new Queue<Data, number, 'welcome'>('mail', { connection });
  const postgres = new Queue('mail', { connection: 'postgres://localhost/db' }, createPostgresBackend);
  const old = new Queue5<Data>('mail', { connection });
  await redrive(plain, await planRedrive(plain));
  await redrive(typed, await planRedrive(typed, { patch: (data: Data) => ({ ...data }) }));
  await redrive(postgres, await planRedrive(postgres));
  await redrive(old, await planRedrive(old));
}
