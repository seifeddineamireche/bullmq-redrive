import { once } from 'node:events';
import { createServer, type AddressInfo, type Socket } from 'node:net';
import { PGlite } from '@electric-sql/pglite';

const SSL_REQUEST = 80877103;
const SYNC = 0x53;
const QUERY = 0x51;
const TERMINATE = 0x58;

/**
 * PostgreSQL inside this process, for tests. All connections share one session, so a connection keeps it from its first
 * message until the whole request is done, or its transaction ends.
 */
export async function startPostgres(): Promise<{ db: PGlite; url: string; stop: () => Promise<void> }> {
  const db = await PGlite.create();
  const sockets = new Set<Socket>();
  const waiting: { socket: Socket; run: () => Promise<void> }[] = [];
  let owner: Socket | undefined;
  let busy = false;

  async function work(): Promise<void> {
    if (busy) return;
    busy = true;
    for (;;) {
      if (owner?.destroyed) {
        await db.exec('ROLLBACK');
        owner = undefined;
      }
      const index = owner ? waiting.findIndex((item) => item.socket === owner) : 0;
      const [item] = index < 0 ? [] : waiting.splice(index, 1);
      if (!item) break;
      await item.run();
      owner = db.isInTransaction() ? item.socket : undefined;
    }
    busy = false;
  }

  const server = createServer((socket) => {
    let buffer = Buffer.alloc(0);
    let started = false;
    let end = 0;
    sockets.add(socket);
    socket.setNoDelay(true);
    socket.on('error', () => {});
    socket.on('close', () => {
      sockets.delete(socket);
      void work();
    });
    socket.on('data', (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      for (;;) {
        const header = started ? 1 : 0;
        if (buffer.length < end + header + 4) return;
        const type = started ? buffer[end] : undefined;
        const next = end + header + buffer.readInt32BE(end + header);
        if (buffer.length < next) return;
        if (!started && buffer.readInt32BE(4) === SSL_REQUEST) {
          buffer = buffer.subarray(next);
          socket.write('N');
          continue;
        }
        end = next;
        if (type === TERMINATE) return void socket.end();
        if (started && type !== SYNC && type !== QUERY) continue;
        started = true;
        const request = new Uint8Array(buffer.subarray(0, end));
        buffer = buffer.subarray(end);
        end = 0;
        waiting.push({
          socket,
          run: () =>
            db.runExclusive(async () => {
              const answer = await db.execProtocolRaw(request);
              if (socket.writable) socket.write(answer);
            })
        });
        void work();
      }
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return {
    db,
    url: `postgres://postgres@127.0.0.1:${(server.address() as AddressInfo).port}/postgres`,
    stop: async () => {
      for (const socket of sockets) socket.destroy();
      server.close();
      await db.close();
    }
  };
}
