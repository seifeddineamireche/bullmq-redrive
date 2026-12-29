import type { RedriveJob, RedriveQueue } from '../src/index.js';

type Outcome = { state: 'completed' | 'unknown' } | { state: 'failed'; reason: string };

/** A queue in memory. `work` says how a job ends when it runs again; undefined means that it never ends. */
export class FakeQueue implements RedriveQueue {
  name = 'mail';
  paused = false;
  duration = 5;
  running = 0;
  maxRunning = 0;
  runs: string[] = [];
  readonly jobs = new Map<string, FakeJob>();

  constructor(public work: (job: FakeJob) => Outcome | undefined = () => ({ state: 'completed' })) {}

  add(id: string, failedReason: string, more: Partial<FakeJob> = {}): FakeJob {
    const job = Object.assign(new FakeJob(this, id, failedReason), { finishedOn: 1000 + this.jobs.size }, more);
    this.jobs.set(id, job);
    return job;
  }

  async getJobs(_types: 'failed', start: number, end: number, asc: boolean): Promise<FakeJob[]> {
    const failed = [...this.jobs.values()].filter((job) => job.state === 'failed');
    failed.sort((a, b) => (asc ? 1 : -1) * ((a.finishedOn ?? 0) - (b.finishedOn ?? 0)));
    return failed.slice(start, end + 1).map((job) => job.copy());
  }

  async getJob(id: string): Promise<FakeJob | undefined> {
    return this.jobs.get(id)?.copy();
  }

  async getJobState(id: string): Promise<string> {
    return this.jobs.get(id)?.state ?? 'unknown';
  }

  async isPaused(): Promise<boolean> {
    return this.paused;
  }
}

export class FakeJob implements RedriveJob {
  name = 'welcome';
  data: any = {};
  opts: any = {};
  timestamp = 1;
  attemptsMade = 3;
  stacktrace: string[] = [];
  state = 'failed';
  finishedOn: number | null | undefined;
  parentKey?: string;
  retryOptions: unknown;

  constructor(
    private readonly queue: FakeQueue,
    readonly id: string,
    public failedReason: string | null
  ) {}

  copy(): FakeJob {
    return Object.assign(new FakeJob(this.queue, this.id, this.failedReason), this, { data: structuredClone(this.data) });
  }

  async updateData(data: any): Promise<void> {
    this.queue.jobs.get(this.id)!.data = JSON.parse(JSON.stringify(data));
  }

  async retry(_state?: 'failed', options?: object): Promise<void> {
    const { queue } = this;
    const job = queue.jobs.get(this.id);
    if (!job) throw new Error(`Missing key for job ${this.id}. reprocessJob`);
    if (job.state !== 'failed') throw new Error(`Job ${this.id} is not in the failed state. reprocessJob`);
    Object.assign(job, { state: 'active', failedReason: null, finishedOn: null, retryOptions: options });
    queue.runs.push(job.id);
    queue.maxRunning = Math.max(queue.maxRunning, ++queue.running);
    const outcome = queue.work(job);
    if (!outcome) return;
    setTimeout(() => {
      queue.running--;
      if (outcome.state === 'unknown') queue.jobs.delete(job.id);
      else Object.assign(job, { state: outcome.state, finishedOn: Date.now() });
      if (outcome.state === 'failed') job.failedReason = outcome.reason;
    }, queue.duration);
  }
}
