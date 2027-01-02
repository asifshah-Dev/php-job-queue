<?php

declare(strict_types=1);

/**
 * PHP Job Queue — demo
 *
 * A working demonstration of the queue:
 *   1. Install the tables
 *   2. Define a handler
 *   3. Push a job
 *   4. Run a worker — process the job
 *   5. Show the result
 *
 * Run: php demo/demo.php
 *
 * Requires a MySQL/MariaDB database. The connection details are at the
 * top of this file — adjust them for your environment.
 */

require __DIR__ . '/../vendor/autoload.php';

use AsifShah\JobQueue\Queue;
use AsifShah\JobQueue\Worker;
use AsifShah\JobQueue\JobHandler;

// ── Database connection ─────────────────────────────────────
$pdo = new PDO(
    'mysql:host=127.0.0.1;dbname=jobqueue_demo',
    'root',
    '',
    [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]
);

// ── The handler ─────────────────────────────────────────────
//
// A job handler is a class that implements JobHandler.
// Its handle() method does the work. If it throws, the job is
// retried with backoff (or moved to failed_jobs after max_attempts).
//
// In a real application, this is where you'd send an email,
// call an API, generate a PDF, etc. For the demo, we just
// print a message.

class SendEmailHandler implements JobHandler
{
    public function handle(array $payload, int $jobId): void
    {
        $to      = $payload['to']      ?? '(no recipient)';
        $subject = $payload['subject'] ?? '(no subject)';

        // Simulate a slow operation
        usleep(200_000); // 200ms

        echo "  ✓ Sending email to {$to}: {$subject}\n";
    }
}

// ── Create the queue ────────────────────────────────────────
$queue = new Queue($pdo);

echo "1. Installing tables...\n";
$queue->install();

// Clean the tables so the demo is reproducible
$pdo->exec("DELETE FROM jobs");
$pdo->exec("DELETE FROM failed_jobs");
echo "   Tables ready.\n\n";

// ── Register the handler ────────────────────────────────────
echo "2. Registering handler 'send_email'...\n";
$queue->register('send_email', SendEmailHandler::class);
echo "   Handler registered.\n\n";

// ── Push a job ──────────────────────────────────────────────
echo "3. Pushing a job to the queue...\n";
$jobId = $queue->push('send_email', [
    'to'      => 'user@example.com',
    'subject' => 'Welcome!',
    'body'    => 'Thanks for signing up.',
]);
echo "   Pushed job #{$jobId}. The user gets a response immediately.\n\n";

// ── Show the job row ────────────────────────────────────────
$job = $pdo->query("SELECT id, job_type, status, attempts, priority, available_at
                    FROM jobs WHERE id = {$jobId}")->fetch(PDO::FETCH_ASSOC);
echo "4. Job in the database:\n";
echo "   id           = {$job['id']}\n";
echo "   job_type     = {$job['job_type']}\n";
echo "   status       = {$job['status']}\n";
echo "   attempts     = {$job['attempts']}\n";
echo "   priority     = {$job['priority']}\n";
echo "   available_at = {$job['available_at']}\n\n";

// ── Run the worker ──────────────────────────────────────────
echo "5. Running a worker to process the job...\n";
$worker = new Worker($queue, ['worker_id' => 'demo-worker']);
$processed = $worker->processOne();

if ($processed) {
    echo "   Job processed.\n\n";
} else {
    echo "   No job to process.\n\n";
}

// ── Show the final status ───────────────────────────────────
$job = $pdo->query("SELECT id, status, attempts FROM jobs WHERE id = {$jobId}")
    ->fetch(PDO::FETCH_ASSOC);
echo "6. Final job status:\n";
echo "   status   = {$job['status']}\n";
echo "   attempts = {$job['attempts']}\n\n";

echo "Done.\n";