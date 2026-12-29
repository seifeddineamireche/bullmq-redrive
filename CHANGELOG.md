# Changelog

## 0.1.0

First release.

- `bullmq-redrive list` groups the failed jobs of a queue by error.
- `bullmq-redrive run` runs failed jobs again: a dry run first, a few jobs at a time, and it stops when they keep failing. It
  can change the data of the jobs, and keeps a copy of each job as it was.
- `planRedrive()`, `redrive()`, `groupFailures()`, `normalizeError()` and `failedJobs()` do the same in your own code.
- BullMQ 5.21 or later and 6 on Redis or Valkey, and BullMQ 6 on PostgreSQL.
