# Changelog

## Unreleased

- Errors that differ only in an IPv6 address, such as `connect ECONNREFUSED ::1:6379`, are one group, as those with an IPv4
  address already were. The ids of these groups change.
- `run --restore <log>` gives the failed jobs of a log the data that they had before that run, for when a patch was wrong.
  Together with `--patch`, a better patch gets that old data.
- With `--flows`, a child always runs before its parent. When both had failed in the same millisecond, the parent could run
  first, and fail again.

## 0.1.0

First release.

- `bullmq-redrive list` groups the failed jobs of a queue by error.
- `bullmq-redrive run` runs failed jobs again: a dry run first, a few jobs at a time, and it stops when they keep failing. It
  can change the data of the jobs, and keeps a copy of each job as it was.
- `planRedrive()`, `redrive()`, `groupFailures()`, `normalizeError()` and `failedJobs()` do the same in your own code.
- BullMQ 5.21 or later and 6 on Redis or Valkey, and BullMQ 6 on PostgreSQL.
