<?php

declare(strict_types=1);

namespace AsifShah\JobQueue;

/**
 * The contract for job handlers.
 *
 * A handler is the code that runs when a job of a given type is processed.
 * Register a handler with `Queue::register($jobType, $handlerClass)`.
 *
 * The worker calls `handle()` with:
 *   - $payload  the job's decoded payload (the array you passed to `push()`)
 *   - $jobId    the job's database ID — stable across retries — useful for
 *               building idempotency keys
 *
 * Returning normally means success. Throwing any Throwable means failure:
 * the worker records the error, increments attempts, and retries with
 * exponential backoff (or moves the job to failed_jobs after max_attempts).
 *
 * Handlers must be idempotent. The queue provides at-least-once delivery:
 * a job may run more than once if a worker crashes mid-execution or a
 * retry follows a partial success. Running the same job twice must have
 * the same effect as running it once.
 */
interface JobHandler
{
    /**
     * Handle the job.
     *
     * @param array $payload  The job's decoded payload.
     * @param int   $jobId    The job's database ID (stable across retries).
     *
     * @throws \Throwable  When the job fails. The worker catches it and
     *                     retries with backoff, or moves the job to
     *                     failed_jobs after max_attempts.
     */
    public function handle(array $payload, int $jobId): void;
}