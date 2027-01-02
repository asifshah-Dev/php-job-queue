# PHP Job Queue

A lightweight, dependency-free job queue for PHP. Push slow or unreliable work to the background, where workers process it with retries, backoff, and dead-lettering. Backed by MySQL.

---

## The problem

Some work doesn't belong in the user's request path:

- Sending an email
- Sending an SMS
- Generating a PDF
- Calling a slow third-party API
- Syncing to an analytics database
- Resizing an uploaded image

This work takes seconds. It can fail. The user shouldn't wait for it. But moving it "after the response" with `fastcgi_finish_request()` gives you no retries, no visibility, and no way to handle failures. When the API is down, the email is lost. When the user retries the request, the email can be sent twice.

**The job queue pattern addresses this.** Producers push jobs to a table. Workers pick them up, execute them, and handle failures with retries and dead-lettering. The user gets a fast response. The slow work happens reliably in the background.

---

## How it works

```
Producer (web request)              Worker (background process)
       │                                       │
       │  push('send_email', [...])            │  claim, run, update
       ▼                                       ▼
   ┌───────────────────────────────────────────────────┐
   │                jobs table (MySQL)                 │
   │                                                   │
   │  id │ job_type   │ payload │ status  │ attempts   │
   │  ───┼────────────┼─────────┼─────────┼─────────   │
   │  1  │ send_email │ {...}   │ pending │ 0          │
   │  2  │ send_sms   │ {...}   │ done    │ 1          │
   └───────────────────────────────────────────────────┘
```

**One job's life:**

1. A web request saves something and pushes a job: a single row in `jobs`.
2. The user gets a response immediately. The work is not done yet.
3. A background worker claims the job atomically (`FOR UPDATE SKIP LOCKED`).
4. The worker runs the job's handler (your code), which does the slow work.
5. On success, the job is marked `done`.
6. On failure, the job is retried with exponential backoff.
7. After `max_attempts` attempts without success, the job is moved to `failed_jobs`, the dead-letter queue.
8. If a worker crashes mid-job, a visibility timeout re-queues the job so another worker can pick it up.

---

## Install

```bash
composer require asifshah-dev/php-job-queue
```

> Not yet published on Packagist. This command will work once v0.1.0 is released.

**Requirements:**

- PHP 8.1+
- MySQL 5.7+ or MariaDB 10.2+

---

## Quick start

**1. Create the tables:**

- The database must exist — create it first

```php
<?php
require 'vendor/autoload.php';

use AsifShah\JobQueue\Queue;

$pdo = new PDO('mysql:host=localhost;dbname=app', 'db_user', 'db_password');
$pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);

$queue = new Queue($pdo);
$queue->install();   // creates the `jobs` and `failed_jobs` tables
```

**2. Write a handler:**

```php
<?php
use AsifShah\JobQueue\JobHandler;

class SendEmailHandler implements JobHandler
{
    public function handle(array $payload, int $jobId): void
    {
        $to      = $payload['to']      ?? null;
        $subject = $payload['subject'] ?? null;
        $body    = $payload['body']    ?? '';

        if (!$to || !$subject) {
            throw new \RuntimeException('Missing required fields');
        }

        // Mailer is a placeholder for your own mail code.
        if (!Mailer::send($to, $subject, $body)) {
            throw new \RuntimeException('Mailer failed');
        }
    }
}
```

**3. Register the handler and run the worker:**

```php
<?php
// worker.php
require 'vendor/autoload.php';
require 'SendEmailHandler.php';

use AsifShah\JobQueue\Queue;
use AsifShah\JobQueue\Worker;

$pdo = new PDO('mysql:host=localhost;dbname=app', 'db_user', 'db_password');
$pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);

$queue = new Queue($pdo);
$queue->register('send_email', SendEmailHandler::class);

$worker = new Worker($queue);
$worker->run();   // runs forever
```

```bash
php worker.php
```

**4. Push a job from your web request:**

```php
<?php
$queue = new Queue($pdo);
$queue->push('send_email', [
    'to'      => 'user@example.com',
    'subject' => 'Welcome!',
    'body'    => 'Thanks for signing up.',
]);

// Return immediately. The email is sent in the background.
```

---

## Transactional push

If `push()` uses the same PDO connection as your open transaction, your data and the job are committed together or not at all.

```php
$pdo->beginTransaction();
// ... save the user ...
$queue->push('send_email', $data);
$pdo->commit();
```

---

## Use cases

Any slow or unreliable work that shouldn't block the user:

- **Send email:** welcome emails, password resets, order confirmations
- **Send SMS:** OTP codes, reminders, notifications
- **Generate PDFs:** invoices, reports, statements
- **Resize images:** user-uploaded photos, thumbnails
- **Sync to analytics:** send events to Mixpanel, Segment, or BigQuery
- **Call external APIs:** webhooks, integrations, third-party services
- **Process payments:** async capture, retries on gateway failure
- **Update search indexes:** Elasticsearch or Meilisearch
- **Clean up old files:** delete expired uploads, purge sessions

The queue is domain-agnostic. It doesn't know what a patient, an order, or a user is. It just processes jobs.

---

## Priority

Push urgent jobs ahead of routine ones:

```php
$queue->push('send_sms', [...], ['priority' => 1]);    // urgent
$queue->push('send_report', [...], ['priority' => 9]); // low
```

Priority is a number from `1` (highest) to `9` (lowest). The default is `5`. Workers claim the highest-priority job first, FIFO within the same priority.

**Note:** There is no fairness guarantee. If high-priority jobs are always present, low-priority jobs can be starved. Multiple queues are not supported in v0.1.

---

## Delayed jobs

Push a job to run later:

```php
$queue->pushLater('send_reminder', ['user_id' => 42], 86400);   // 24 hours later
```

The job is inserted with `available_at` set 86400 seconds in the future. Workers skip it until then.

---

## Retries and backoff

If a handler throws an exception, the job is retried with exponential backoff:

| Failed attempt | Delay before next attempt |
|---|---|
| 1 | 2 minutes |
| 2 | 4 minutes |
| 3 | 8 minutes |
| 4 | 16 minutes |
| 5 | 32 minutes |

Delays are capped at 60 minutes. Attempts are counted when a job is claimed, so a worker crash also uses one. After `max_attempts` attempts without success (default: `3`), the job is moved to `failed_jobs` and is not retried. With the default, a job is retried twice: after 2 minutes and after 4 minutes.

---

## Failure handling

| Case | What happens |
|---|---|
| Handler throws an exception | Retried with backoff |
| Last allowed attempt fails | Moved to `failed_jobs` |
| Unknown `job_type` | Moved to `failed_jobs` immediately |
| Unreadable payload | Moved to `failed_jobs` immediately |
| Worker crashes | Recovered after the visibility timeout |
| Stale worker finishes late | Its update is ignored |

Each claim writes a unique `claim_token`, stored separately from `locked_by` (the worker ID). Completion and failure updates must match the token. This prevents a slow worker from overwriting a job that was reclaimed by another worker. It does not stop the handler from running twice, so handlers must still be idempotent.

`failed_jobs` stores `job_type`, `payload`, `attempts`, `last_error` and `failed_at`.

---

## Configuration

Pass options to the `Queue` constructor:

```php
$queue = new Queue($pdo, [
    'table'                => 'jobs',
    'failed_table'         => 'failed_jobs',
    'default_priority'     => 5,
    'default_max_attempts' => 3,
    'visibility_timeout'   => 300,   // seconds (5 minutes)
    'sleep'                => 1,     // seconds to wait when the queue is empty
]);
```

---

## At-least-once delivery

**The queue provides at-least-once delivery.** A job may run more than once, for example if a worker crashes mid-execution or a retry follows a partial success.

**Your handlers must be idempotent.** Running the same job twice must have the same effect as running it once.

The job ID passed to `handle()` stays the same across retries, so you can build idempotency keys from it.

- **Send email:** use a unique idempotency key and check "already sent?" before sending.
- **Charge payment:** use the payment provider's idempotency key.
- **Sync to analytics:** use an upsert, not an insert.
- **Generate PDF:** overwrite the file, don't append.

**Why not "exactly once"?** A queue can't guarantee it when a handler has external side effects: a worker can crash after doing the work but before recording it. At-least-once delivery plus idempotent handlers gives you effectively-once results.

---

## Visibility timeout

If a worker crashes mid-job, the job would be stuck in `processing` forever. The visibility timeout recovers it.

On every loop iteration, the worker re-queues abandoned jobs:

```sql
UPDATE jobs
   SET status = 'pending',
       locked_at = NULL,
       locked_by = NULL,
       claim_token = NULL,
       available_at = NOW() + INTERVAL LEAST(POW(2, attempts), 60) MINUTE
 WHERE status = 'processing'
   AND locked_at < NOW() - INTERVAL 300 SECOND   -- visibility_timeout
   AND attempts < max_attempts;
```

Recovered jobs wait for the same backoff as failed ones. An abandoned job that has used all its attempts is moved to `failed_jobs` instead.

**Set the visibility timeout longer than your longest-running job.** If a job can take 10 minutes, set the timeout to 15. Otherwise it will be re-queued while still running, and the handler will run twice.

---

## Multiple workers

Run as many workers as you need:

```bash
# Terminal 1
php worker.php

# Terminal 2
php worker.php
```

Workers cooperate through the shared MySQL table. The atomic claim prevents two workers from claiming the same job at the same time. Add workers for more throughput, or remove them to reduce load.

---

## The design

- **The queue is a MySQL table.** `INSERT` to push, `UPDATE` to mark done.
- **Atomic claim:** in one transaction, `SELECT ... FOR* *UPDATE` locks a row and `UPDATE` marks it `processing`.
- **Retries:** an `attempts` counter and an `available_at` timestamp. Failed jobs go back to `pending` with a future `available_at`.
- **Visibility timeout:** any `processing` job with `locked_at` older than the timeout is recovered.
- **Dead-letter:** after `max_attempts` attempts without success, the job is moved to `failed_jobs` for review.
- **Priority:** higher priority is claimed first, then FIFO.

---

## Worker behavior

- **Attempts:** `attempts` goes up when a job is claimed, so crashes count too.
- **Claim token:** each claim writes a unique `claim_token`. Completion and failure updates must match it.
- **Indexes:** `(status, priority, available_at, id)` for claiming and `(status, locked_at)` for recovery.
- **Idle polling:** when there are no jobs, the worker sleeps before checking again.
- **Lost connections:** the worker exits if the database connection drops. Run it under a process manager such as Supervisor or systemd to restart it.
- **Graceful shutdown:** on `SIGTERM`, the worker finishes the current job and then exits (requires the `pcntl` extension). `pcntl` is not available on Windows, where interrupted jobs are recovered by the visibility timeout.

---

## Roadmap (not in v0.1)

- Retry jobs from `failed_jobs`
- Clean up old `done` rows
- Job timeouts and lock extension for long jobs
- Register handler objects or factories
- Worker limits on job count and memory
- Logging and queue statistics

---

## Origin story

This package grew out of a job-queue pattern I built for an **offline-first hospital system**. That system's outbox, a specialized queue for syncing local data to the server, had the same core concepts: producers push, workers process, retry on failure, dead-letter after N attempts.

This is the general version for any PHP application.

---

## Testing

```bash
composer install
./vendor/bin/phpunit
```

The test suite will cover atomic claims under concurrent workers, retry with backoff, visibility timeout recovery, dead-lettering after max attempts, priority ordering, and delayed jobs.

---

## License

MIT. See [LICENSE](LICENSE).

---

## Contributing

Issues and pull requests are welcome. For major changes, please open an issue first to discuss what you'd like to change.