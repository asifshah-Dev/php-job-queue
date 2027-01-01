# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

_Nothing yet._

---

## [0.1.0] - 2026-01-01

First public release.

### Added

- **`Queue`** class with `push()`, `pushLater()`, `register()`, and `install()` methods.
- **`Worker`** class with `run()` for processing jobs in a loop.
- **`JobHandler`** interface for defining job handlers.
- **`jobs`** table — the queue itself — with priority, attempts, `available_at`, `locked_at`, `locked_by`, and `claim_token` columns.
- **`failed_jobs`** table — the dead-letter queue — with `job_type`, `payload`, `attempts`, `last_error`, and `failed_at`.
- **Atomic claim** via `SELECT ... FOR UPDATE SKIP LOCKED` — multiple workers can run against the same queue without duplicate claims.
- **Claim tokens** — each claim gets a unique token; completion and failure updates match it; a slow worker whose job was reclaimed cannot overwrite the newer claim.
- **Retries with exponential backoff** — `2 ^ attempts` minutes, capped at 60 minutes.
- **Attempts at claim time** — attempts are counted when a job is claimed, so worker crashes count toward `max_attempts`.
- **Visibility timeout** — jobs stuck in `processing` past the timeout are recovered (with the same backoff as failed jobs).
- **Dead-lettering** — after `max_attempts` attempts without success, jobs are moved to `failed_jobs`.
- **Bad job handling** — unknown `job_type` or unreadable payloads go straight to `failed_jobs` (no retry).
- **Priority** — jobs with higher priority (lower number) are claimed first; FIFO within the same priority.
- **Delayed jobs** — `pushLater()` inserts a job with a future `available_at`.
- **Graceful shutdown** — on `SIGTERM`, the worker finishes the current job and exits (requires `pcntl`; not available on Windows — interrupted jobs are recovered by the visibility timeout).
- **Connection loss handling** — the worker exits if the database connection drops; run it under a process manager (Supervisor, systemd) to restart it.
- **Transactional push** — when `push()` is called inside a caller's transaction on the same PDO connection, the job commits or rolls back with the caller's data.

### Requirements

- PHP 8.1+
- MySQL 8.0+ (for `FOR UPDATE SKIP LOCKED`)
- `ext-pdo`
- `ext-json`

### Not included (roadmap for a later version)

- Retrying jobs from `failed_jobs`
- Cleaning up old `done` rows
- Job timeouts and lock extension for long-running jobs
- Registering handler objects or factories
- Worker limits on job count and memory
- Logging and queue statistics
- Multiple queues and strict fairness

---

[Unreleased]: https://github.com/asifshah-dev/php-job-queue/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/asifshah-dev/php-job-queue/releases/tag/v0.1.0