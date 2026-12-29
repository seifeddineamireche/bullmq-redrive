import type { RedriveResult } from './types.js';

export type RedriveErrorCode = 'invalid-option' | 'paused' | 'wrong-queue' | 'backup-failed' | 'queue-failed';

export class RedriveError extends Error {
  readonly code: RedriveErrorCode;
  /** What was done before the error. Only set when the run had started. */
  readonly result?: RedriveResult;

  constructor(code: RedriveErrorCode, message: string, options: { cause?: unknown; result?: RedriveResult } = {}) {
    super(message, 'cause' in options ? { cause: options.cause } : undefined);
    this.name = 'RedriveError';
    this.code = code;
    if (options.result) this.result = options.result;
  }
}

export function messageOf(error: unknown): string {
  return error instanceof Error ? error.message || error.name : String(error);
}
