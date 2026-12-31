/** The parts of a BullMQ job that this package uses. Jobs of BullMQ 5 and 6 fit. */
export interface RedriveJob {
  id?: string | undefined;
  name: string;
  data: any;
  opts?: any;
  timestamp?: number | undefined;
  failedReason?: string | null | undefined;
  finishedOn?: number | null | undefined;
  attemptsMade?: number | undefined;
  stacktrace?: string[] | null | undefined;
  parentKey?: string | undefined;
  retry(state?: 'failed', opts?: { resetAttemptsMade?: boolean; resetAttemptsStarted?: boolean }): Promise<void>;
  updateData(data: any): Promise<void>;
}

/** The parts of a BullMQ queue that this package uses. Pass your own `Queue`. */
export interface RedriveQueue {
  name: string;
  getJobs(types: 'failed', start: number, end: number, asc: boolean): Promise<(RedriveJob | undefined)[]>;
  getJob(id: string): Promise<RedriveJob | undefined>;
  getJobState(id: string): Promise<string>;
  isPaused(): Promise<boolean>;
}

/** Returns the new data of a job. It gets its own copy, so changing and returning that copy is fine. */
export type Patch = (data: any, job: { id: string; name: string; failedReason: string }) => unknown;

/** Which failed jobs to take. A job must fit every filter that is set. */
export interface SelectOptions {
  /** Text that the error contains (upper and lower case are the same), or a regular expression. */
  error?: string | RegExp;
  /** The `id` of one or more groups of `groupFailures()`. */
  group?: string | string[];
  name?: string | string[];
  id?: string | string[];
  /** Jobs that failed at this time or later. */
  since?: Date | number;
  /** Jobs that failed at this time or earlier. */
  until?: Date | number;
  /** Any other condition. */
  where?: (job: RedriveJob) => boolean;
  /** Take at most this many jobs, those that failed first. */
  limit?: number;
  /** Also take jobs of a flow: children, and parents that failed because of a child. Default: false. */
  includeFlows?: boolean;
}

export interface PlanOptions extends SelectOptions {
  /** Changes the data of each job before it runs again. */
  patch?: Patch;
}

export interface FailureGroup {
  /** Short and stable: the same error gives the same id in every run. */
  id: string;
  /** The first line of the error, with numbers, ids, addresses and dates replaced. */
  error: string;
  count: number;
  /** Job names and how many jobs each one has. */
  names: Record<string, number>;
  firstFailedAt?: number;
  lastFailedAt?: number;
  /** Up to 3 job ids, those that failed last. */
  sampleIds: string[];
}

export interface PlannedJob {
  id: string;
  name: string;
  failedReason: string;
  finishedOn: number | null;
}

export interface Change {
  /** For example `customer.phones[0]`. Empty when the data as a whole changes. */
  path: string;
  before?: unknown;
  after?: unknown;
}

export interface Plan {
  queue: string;
  /** Failed jobs that were read. */
  scanned: number;
  /** In the order in which they run: the job that failed first comes first, and a child comes before its parent. */
  jobs: PlannedJob[];
  groups: FailureGroup[];
  /** Jobs that fit the filters, but were left out because they are part of a flow. */
  flowJobs: number;
  /** Set when there is a patch. */
  patch?: {
    apply: Patch;
    changed: number;
    unchanged: number;
    /** The patch threw an error for these jobs. They are not redriven. */
    errors: { id: string; message: string }[];
    /** What changes in the first jobs. Values that look secret are hidden. */
    previews: { id: string; changes: Change[] }[];
  };
}

/** A job as it was before this package touched it. */
export interface JobSnapshot {
  id: string;
  name: string;
  data: unknown;
  opts: unknown;
  timestamp: number | null;
  failedReason: string;
  finishedOn: number | null;
  attemptsMade: number | null;
  stacktrace: string[];
}

export type RedriveEvent =
  | { type: 'redriven'; id: string }
  | { type: 'completed'; id: string }
  | { type: 'gone'; id: string }
  | { type: 'failed'; id: string; reason: string }
  | { type: 'skipped'; id: string; why: SkipReason; message: string };

/**
 * - `missing`: the job is no longer in the queue.
 * - `changed`: it was retried by someone else, or failed again, after the plan was made.
 * - `patch`: the patch threw an error, or returned nothing.
 * - `retry`: BullMQ refused to retry it.
 */
export type SkipReason = 'missing' | 'changed' | 'patch' | 'retry';

export interface RedriveOptions {
  /** Stop when this many jobs have failed again. Default: 3. */
  maxFailures?: number;
  /** Never have more redriven jobs than this waiting or running at one time. Default: 10. */
  inFlight?: number;
  /** Redrive at most this many jobs per second. Default: no limit of its own. */
  rate?: number;
  /** Stop when no redriven job finishes for this long, in milliseconds. Default: 60000. */
  timeout?: number;
  /** Give the jobs all their attempts again. Needs BullMQ 5.66 or later. Default: false, so they get one attempt. */
  resetAttempts?: boolean;
  /** Is called with each job before it is touched. If it throws, the run ends and that job stays as it was. */
  backup?: (job: JobSnapshot) => void | Promise<void>;
  onEvent?: (event: RedriveEvent) => void;
  /** Stops the run. Jobs that are already back in the queue still run. */
  signal?: AbortSignal;
}

export interface RedriveResult {
  /** Jobs that were put back in the queue. */
  redriven: number;
  completed: number;
  /** Finished and removed by the queue's own settings (`removeOnComplete`), so how they ended is not known. */
  gone: number;
  failedAgain: { id: string; reason: string }[];
  skipped: { id: string; why: SkipReason; message: string }[];
  /** Redriven, but not finished when the run ended. */
  pending: string[];
  /** Not touched, because the run stopped early. */
  notStarted: number;
  /** Why the run stopped early. Not set when every job of the plan had its turn. */
  stopped?: 'max-failures' | 'timeout' | 'aborted';
}
