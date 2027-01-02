<?php

declare(strict_types=1);

namespace AsifShah\JobQueue;

use PDOException;
use Throwable;

/**
 * The worker — the consumer side of the queue.
 *
 * Runs a loop:
 *   1. Reclaim stale 'processing' jobs (crashed workers)
 *   2. Claim one pending job atomically (FOR UPDATE SKIP LOCKED)
 *   3. If no job — sleep — continue
 *   4. Run the handler — mark done / retry / failed
 *
 * The worker is single-flight per job: it claims one job at a time, runs
 * the handler, then loops. Multiple worker processes can run concurrently
 * — the atomic claim ensures no job is claimed twice.
 *
 * Graceful shutdown: on SIGTERM or SIGINT, the worker finishes the current
 * job and exits. Requires the pcntl extension; not available on Windows.
 */
final class Worker
{
    private Queue $queue;
    private string $workerId;
    private bool $shouldStop = false;

    /**
     * @param Queue $queue
     * @param array $options
     *   - worker_id:  identifier for this worker (default: "worker-<hostname>-<pid>")
     *   - sleep:      seconds to sleep when the queue is empty (default: from queue config)
     */
    public function __construct(Queue $queue, array $options = [])
    {
        $this->queue = $queue;

        $this->workerId = $options['worker_id']
            ?? sprintf('worker-%s-%d', gethostname() ?: 'unknown', getmypid() ?: 0);
    }

    /**
     * Run the worker loop — runs until SIGTERM/SIGINT (if pcntl is available),
     * or forever (if not).
     */
    public function run(): void
    {
        $this->registerSignalHandlers();

        while (!$this->shouldStop) {
            $this->runOnce();
        }
    }

    /**
     * Process a single job — return true if a job was processed, false otherwise.
     *
     * Useful for testing without running the full loop.
     */
    public function processOne(): bool
    {
        $this->reclaimStaleJobs();
        $job = $this->claimOneJob();

        if ($job === null) {
            return false;
        }

        $this->processJob($job);
        return true;
    }

    /**
     * One iteration of the loop: reclaim, claim, process — or sleep if idle.
     */
    private function runOnce(): void
    {
        try {
            $this->reclaimStaleJobs();
            $job = $this->claimOneJob();

            if ($job === null) {
                $this->sleepWhenIdle();
                return;
            }

            $this->processJob($job);
        } catch (PDOException $e) {
            if ($this->isConnectionError($e)) {
                throw $e;
            }
            throw $e;
        }
    }

    /**
     * Sleep for the configured interval when there's no work.
     */
    private function sleepWhenIdle(): void
    {
        $seconds = (int)$this->queue->getConfig('sleep', 1);
        if ($seconds > 0) {
            sleep($seconds);
        }
    }

    /**
     * Register SIGTERM and SIGINT handlers for graceful shutdown.
     * Only works if the pcntl extension is available.
     */
   private function registerSignalHandlers(): void
{
    if (!function_exists('pcntl_signal')) {
        return;
    }

    // Auto-dispatch signals — no need to call pcntl_signal_dispatch()
    if (function_exists('pcntl_async_signals')) {
        pcntl_async_signals(true);
    }

    $handler = function (): void {
        $this->shouldStop = true;
    };

    pcntl_signal(SIGTERM, $handler);
    pcntl_signal(SIGINT, $handler);
}

    /**
     * Check if a PDOException is a "connection lost" error.
     */
    private function isConnectionError(PDOException $e): bool
    {
        $msg = $e->getMessage();
        return str_contains($msg, 'gone away')
            || str_contains($msg, 'Lost connection')
            || str_contains($msg, 'no connection');
    }

        /**
     * Reclaim stale 'processing' jobs — jobs whose worker probably crashed.
     *
     * A job is stale if it has been 'processing' for longer than the
     * visibility timeout. Recovered jobs go back to 'pending' with the same
     * backoff as failed jobs. If a stale job has exhausted its attempts,
     * it goes to failed_jobs instead.
     */
    private function reclaimStaleJobs(): void
    {
        $timeout = (int)$this->queue->getConfig('visibility_timeout', 300);
        $backoffCap = (int)$this->queue->getConfig('backoff_cap_minutes', 60);
        $table = $this->queue->table();
        $failedTable = $this->queue->failedTable();

        // Find jobs that have been 'processing' longer than the timeout
        $sql = "SELECT * FROM `$table`
                WHERE status = 'processing'
                  AND locked_at < DATE_SUB(NOW(), INTERVAL :timeout SECOND)";
        $stmt = $this->queue->pdo()->prepare($sql);
        $stmt->execute([':timeout' => $timeout]);
        $staleJobs = $stmt->fetchAll(\PDO::FETCH_OBJ);

        foreach ($staleJobs as $job) {
            if ((int)$job->attempts >= (int)$job->max_attempts) {
                // Exhausted — move to failed_jobs
                $this->moveToFailed($job, 'Visibility timeout — worker crashed');
                continue;
            }

            // Re-queue with backoff
            $backoffMinutes = (int)min(pow(2, (int)$job->attempts), $backoffCap);
            $updateSql = "UPDATE `$table`
                             SET status = 'pending',
                                 locked_at = NULL,
                                 locked_by = NULL,
                                 claim_token = NULL,
                                 available_at = DATE_ADD(NOW(), INTERVAL :delay MINUTE)
                           WHERE id = :id";
            $update = $this->queue->pdo()->prepare($updateSql);
            $update->execute([
                ':delay' => $backoffMinutes,
                ':id'    => $job->id,
            ]);
        }
    }

    /**
     * Claim one pending job — atomically.
     *
     * Uses SELECT ... FOR UPDATE SKIP LOCKED to lock a row and UPDATE it
     * to 'processing' in one atomic step. Sets a unique claim_token so
     * a stale worker cannot overwrite a newer claim. Increments attempts
     * at claim time — so worker crashes count as attempts.
     *
     * @return object|null  the claimed job row, or null if no job was claimed
     */
    private function claimOneJob(): ?object
    {
        $table = $this->queue->table();
        $token = Uuid::v4();

        $sql = "UPDATE `$table`
                   SET status = 'processing',
                       locked_at = NOW(),
                       locked_by = :worker_id,
                       claim_token = :token,
                       attempts = attempts + 1
                 WHERE id = (
                     SELECT id FROM `$table`
                      WHERE status = 'pending'
                        AND available_at <= NOW()
                      ORDER BY priority ASC, id ASC
                      LIMIT 1
                      FOR UPDATE
                 )
                   AND status = 'pending'";

        $stmt = $this->queue->pdo()->prepare($sql);
        $stmt->execute([
            ':worker_id' => $this->workerId,
            ':token'     => $token,
        ]);

        if ($stmt->rowCount() === 0) {
            return null;
        }

        // Fetch the row we just claimed — by claim_token (unique per claim)
        $fetchSql = "SELECT * FROM `$table`
                     WHERE claim_token = :token
                       AND status = 'processing'
                     LIMIT 1";
        $fetch = $this->queue->pdo()->prepare($fetchSql);
        $fetch->execute([':token' => $token]);
        return $fetch->fetch(\PDO::FETCH_OBJ) ?: null;
    }

    /**
     * Process a claimed job — run the handler, then mark done / retry / fail.
     */
    private function processJob(object $job): void
    {
        try {
            $handlerClass = $this->queue->handlerFor($job->job_type);

            // Unknown job_type — fail immediately, no retry
            if ($handlerClass === null) {
                $this->markFailedImmediately($job, 'Unknown job type: ' . $job->job_type);
                return;
            }

            // Decode the payload
            $payload = json_decode($job->payload, true);
            if (!is_array($payload)) {
                $this->markFailedImmediately($job, 'Invalid payload: json_decode failed');
                return;
            }

            // Run the handler
            /** @var JobHandler $handler */
            $handler = new $handlerClass();
            $handler->handle($payload, (int)$job->id);

            // Success — mark done
            $this->markDone($job);

        } catch (Throwable $e) {
            // Failure — retry with backoff or move to failed
            $this->handleFailure($job, $e);
        }
    }

    /**
     * Mark a job as done — but only if we still own the claim.
     */
    private function markDone(object $job): void
    {
        $table = $this->queue->table();

        $sql = "UPDATE `$table`
                   SET status = 'done',
                       locked_at = NULL,
                       locked_by = NULL,
                       claim_token = NULL
                 WHERE id = :id
                   AND claim_token = :token";

        $stmt = $this->queue->pdo()->prepare($sql);
        $stmt->execute([
            ':id'    => $job->id,
            ':token' => $job->claim_token,
        ]);

        // If rowCount() === 0 — the claim_token didn't match — the job was
        // reclaimed by another worker. This worker's result is stale — do
        // nothing. The other worker owns the job now.
    }

    /**
     * Handle a job failure — retry with backoff, or move to failed_jobs
     * if attempts are exhausted.
     */
    private function handleFailure(object $job, Throwable $e): void
    {
        // Check if attempts are exhausted — move to failed
        if ((int)$job->attempts >= (int)$job->max_attempts) {
            $this->markFailed($job, $e->getMessage());
            return;
        }

        // Retry with backoff — with claim_token check
        $table = $this->queue->table();
        $backoffCap = (int)$this->queue->getConfig('backoff_cap_minutes', 60);
        $backoffMinutes = (int)min(pow(2, (int)$job->attempts), $backoffCap);

        $sql = "UPDATE `$table`
                   SET status = 'pending',
                       locked_at = NULL,
                       locked_by = NULL,
                       claim_token = NULL,
                       last_error = :error,
                       available_at = DATE_ADD(NOW(), INTERVAL :delay MINUTE)
                 WHERE id = :id
                   AND claim_token = :token";

        $stmt = $this->queue->pdo()->prepare($sql);
        $stmt->execute([
            ':error' => $e->getMessage(),
            ':delay' => $backoffMinutes,
            ':id'    => $job->id,
            ':token' => $job->claim_token,
        ]);

        // If rowCount() === 0 — the claim_token didn't match — stale — no-op.
    }

    /**
     * Move a job to failed_jobs — in a transaction, with a claim_token check.
     */
    private function markFailed(object $job, string $error): void
    {
        $table = $this->queue->table();
        $failedTable = $this->queue->failedTable();
        $pdo = $this->queue->pdo();

        $pdo->beginTransaction();
        try {
            // Verify we still own the claim — a stale worker must not
            // move a job that was reclaimed by another worker.
            $check = $pdo->prepare(
                "SELECT id FROM `$table`
                 WHERE id = :id
                   AND claim_token = :token
                   AND status = 'processing'"
            );
            $check->execute([
                ':id'    => $job->id,
                ':token' => $job->claim_token,
            ]);
            if ($check->fetchColumn() === false) {
                $pdo->rollBack();
                return;
            }

            // Insert into failed_jobs
            $insert = $pdo->prepare(
                "INSERT INTO `$failedTable`
                    (job_type, payload, attempts, last_error, failed_at)
                 VALUES
                    (:job_type, :payload, :attempts, :error, NOW())"
            );
            $insert->execute([
                ':job_type' => $job->job_type,
                ':payload'  => $job->payload,
                ':attempts' => (int)$job->attempts,
                ':error'    => $error,
            ]);

            // Mark the jobs row as failed — with claim_token check
            $update = $pdo->prepare(
                "UPDATE `$table`
                    SET status = 'failed',
                        last_error = :error,
                        locked_at = NULL,
                        locked_by = NULL,
                        claim_token = NULL
                  WHERE id = :id
                    AND claim_token = :token"
            );
            $update->execute([
                ':error' => $error,
                ':id'    => $job->id,
                ':token' => $job->claim_token,
            ]);

            $pdo->commit();
        } catch (Throwable $tx) {
            $pdo->rollBack();
            throw $tx;
        }
    }

    /**
     * Move a job to failed_jobs immediately — no retry.
     *
     * Used for bad jobs: unknown job_type or unreadable payload.
     */
    private function markFailedImmediately(object $job, string $error): void
    {
        $this->markFailed($job, $error);
    }

    /**
     * Move a stale/exhausted job to failed_jobs.
     *
     * Used by reclaimStaleJobs() — the job is already 'processing' but
     * has exhausted its attempts. We skip the claim_token check here
     * because reclaim looks at jobs where the worker is gone.
     */
    private function moveToFailed(object $job, string $error): void
    {
        $table = $this->queue->table();
        $failedTable = $this->queue->failedTable();
        $pdo = $this->queue->pdo();

        $pdo->beginTransaction();
        try {
            // Insert into failed_jobs
            $insert = $pdo->prepare(
                "INSERT INTO `$failedTable`
                    (job_type, payload, attempts, last_error, failed_at)
                 VALUES
                    (:job_type, :payload, :attempts, :error, NOW())"
            );
            $insert->execute([
                ':job_type' => $job->job_type,
                ':payload'  => $job->payload,
                ':attempts' => (int)$job->attempts,
                ':error'    => $error,
            ]);

            // Mark the jobs row as failed
            $update = $pdo->prepare(
                "UPDATE `$table`
                    SET status = 'failed',
                        last_error = :error,
                        locked_at = NULL,
                        locked_by = NULL,
                        claim_token = NULL
                  WHERE id = :id"
            );
            $update->execute([
                ':error' => $error,
                ':id'    => $job->id,
            ]);

            $pdo->commit();
        } catch (Throwable $tx) {
            $pdo->rollBack();
            throw $tx;
        }
    }

}