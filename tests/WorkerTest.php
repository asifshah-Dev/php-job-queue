<?php

declare(strict_types=1);

namespace AsifShah\JobQueue\Tests;

use AsifShah\JobQueue\JobHandler;
use AsifShah\JobQueue\Queue;
use AsifShah\JobQueue\Worker;
use PDO;
use PHPUnit\Framework\TestCase;

final class WorkerTest extends TestCase
{
    private PDO $pdo;
    private Queue $queue;
    private Worker $worker;

    protected function setUp(): void
    {
        $this->pdo = test_pdo();
        $this->queue = new Queue($this->pdo, [
            'visibility_timeout' => 300,
            'backoff_cap_minutes' => 60,
        ]);
        $this->queue->install();
        test_clean_tables($this->pdo);

        $this->worker = new Worker($this->queue, ['worker_id' => 'test-worker']);
    }

    // ── Basic processing ────────────────────────────────────

    public function testProcessOneReturnsFalseWhenNoJobs(): void
    {
        $this->assertFalse($this->worker->processOne());
    }

    public function testProcessOneReturnsTrueWhenJobAvailable(): void
    {
        $this->queue->register('test_job', SuccessHandler::class);
        $jobId = $this->queue->push('test_job', ['value' => 42]);

        $this->assertTrue($this->worker->processOne());

        $row = $this->fetchJob($jobId);
        $this->assertSame('done', $row->status);
        $this->assertSame(1, (int)$row->attempts);
    }

    public function testHandlerReceivesPayloadAndJobId(): void
    {
        SuccessHandler::$lastPayload = null;
        SuccessHandler::$lastJobId = null;

        $this->queue->register('test_job', SuccessHandler::class);
        $jobId = $this->queue->push('test_job', ['foo' => 'bar']);

        $this->worker->processOne();

        $this->assertSame(['foo' => 'bar'], SuccessHandler::$lastPayload);
        $this->assertSame($jobId, SuccessHandler::$lastJobId);
    }

    // ── Failure and retry ──────────────────────────────────

    public function testHandlerFailureRetriesWithBackoff(): void
    {
        $this->queue->register('failing_job', FailingHandler::class);
        $jobId = $this->queue->push('failing_job', []);

        $this->worker->processOne();

        $row = $this->fetchJob($jobId);
        $this->assertSame('pending', $row->status);
        $this->assertSame(1, (int)$row->attempts);
        $this->assertStringContainsString('Handler failed', $row->last_error);

        // available_at should be ~2 minutes in the future (2^1 = 2)
        $delay = strtotime($row->available_at) - time();
        $this->assertGreaterThan(100, $delay);
        $this->assertLessThan(140, $delay);
    }

    public function testMaxAttemptsMovesJobToFailed(): void
    {
        $this->queue->register('failing_job', FailingHandler::class);
        $jobId = $this->queue->push('failing_job', [], ['max_attempts' => 2]);

        $this->worker->processOne();
        $row = $this->fetchJob($jobId);
        $this->assertSame('pending', $row->status);
        $this->assertSame(1, (int)$row->attempts);

        $this->pdo->exec("UPDATE jobs SET available_at = NOW() WHERE id = {$jobId}");

        $this->worker->processOne();
        $row = $this->fetchJob($jobId);
        $this->assertSame('failed', $row->status);
        $this->assertSame(2, (int)$row->attempts);

        $failed = $this->pdo->query("SELECT * FROM failed_jobs")->fetchAll(PDO::FETCH_OBJ);
        $this->assertCount(1, $failed);
        $this->assertSame('failing_job', $failed[0]->job_type);
        $this->assertSame(2, (int)$failed[0]->attempts);
        $this->assertStringContainsString('Handler failed', $failed[0]->last_error);
    }

    // ── Bad jobs ───────────────────────────────────────────

    public function testUnknownJobTypeMovesToFailedImmediately(): void
    {
        $jobId = $this->queue->push('unknown_type', ['x' => 1]);

        $this->worker->processOne();

        $row = $this->fetchJob($jobId);
        $this->assertSame('failed', $row->status);
        $this->assertSame(1, (int)$row->attempts);

        $failed = $this->pdo->query("SELECT * FROM failed_jobs")->fetchAll(PDO::FETCH_OBJ);
        $this->assertCount(1, $failed);
        $this->assertStringContainsString('Unknown job type', $failed[0]->last_error);
    }

    // ── Priority and FIFO ──────────────────────────────────

    public function testPriorityIsRespected(): void
    {
        $this->queue->register('test_job', SuccessHandler::class);

        $lowId    = $this->queue->push('test_job', ['n' => 'low'],  ['priority' => 9]);
        $normalId = $this->queue->push('test_job', ['n' => 'norm'], ['priority' => 5]);
        $highId   = $this->queue->push('test_job', ['n' => 'high'], ['priority' => 1]);

        $this->worker->processOne();
        $this->assertSame('done', $this->fetchJob($highId)->status);
        $this->assertSame('pending', $this->fetchJob($lowId)->status);
        $this->assertSame('pending', $this->fetchJob($normalId)->status);

        $this->worker->processOne();
        $this->assertSame('done', $this->fetchJob($normalId)->status);
        $this->assertSame('pending', $this->fetchJob($lowId)->status);

        $this->worker->processOne();
        $this->assertSame('done', $this->fetchJob($lowId)->status);
    }

    public function testFifoWithinSamePriority(): void
    {
        $this->queue->register('test_job', SuccessHandler::class);

        $firstId  = $this->queue->push('test_job', ['n' => 'first'],  ['priority' => 5]);
        $secondId = $this->queue->push('test_job', ['n' => 'second'], ['priority' => 5]);

        $this->worker->processOne();
        $this->assertSame('done', $this->fetchJob($firstId)->status);
        $this->assertSame('pending', $this->fetchJob($secondId)->status);
    }

    // ── Delayed jobs ───────────────────────────────────────

    public function testDelayedJobIsNotClaimed(): void
    {
        $this->queue->register('test_job', SuccessHandler::class);
        $jobId = $this->queue->pushLater('test_job', ['x' => 1], 3600);

        $processed = $this->worker->processOne();
        $this->assertFalse($processed);

        $row = $this->fetchJob($jobId);
        $this->assertSame('pending', $row->status);
        $this->assertSame(0, (int)$row->attempts);
    }

    // ── Visibility timeout ─────────────────────────────────

    public function testVisibilityTimeoutRecoversStaleJob(): void
    {
        $this->queue->register('test_job', SuccessHandler::class);
        $jobId = $this->queue->push('test_job', ['x' => 1]);

        // Simulate a crashed worker — status processing, locked 10 min ago
        $this->pdo->exec(
            "UPDATE jobs
                SET status = 'processing',
                    locked_at = DATE_SUB(NOW(), INTERVAL 10 MINUTE),
                    locked_by = 'crashed-worker',
                    claim_token = 'some-old-token',
                    attempts = 1
              WHERE id = {$jobId}"
        );

        // processOne() — reclaim runs — job is re-queued with backoff
        $processed = $this->worker->processOne();

        // Reclaim re-queued the job — available_at is in the future — not claimable yet
        $this->assertFalse($processed, 'Job is re-queued with backoff — not claimable yet');

        $row = $this->fetchJob($jobId);
        $this->assertSame('pending', $row->status);
        $this->assertSame(1, (int)$row->attempts);

        // available_at should be ~2 minutes in the future (2^1 = 2)
        $delay = strtotime($row->available_at) - time();
        $this->assertGreaterThan(100, $delay);
        $this->assertLessThan(140, $delay);

        // Manually make it available now
        $this->pdo->exec("UPDATE jobs SET available_at = NOW() WHERE id = {$jobId}");

        // Process — claim and run the handler
        $processed = $this->worker->processOne();
        $this->assertTrue($processed);

        $row = $this->fetchJob($jobId);
        $this->assertSame('done', $row->status);
        $this->assertSame(2, (int)$row->attempts);
    }

    public function testStaleJobThatExhaustedAttemptsGoesToFailed(): void
    {
        $this->queue->register('test_job', SuccessHandler::class);
        $jobId = $this->queue->push('test_job', ['x' => 1], ['max_attempts' => 1]);

        $this->pdo->exec(
            "UPDATE jobs
                SET status = 'processing',
                    locked_at = DATE_SUB(NOW(), INTERVAL 10 MINUTE),
                    locked_by = 'crashed-worker',
                    claim_token = 'some-old-token',
                    attempts = 1
              WHERE id = {$jobId}"
        );

        $this->worker->processOne();

        $row = $this->fetchJob($jobId);
        $this->assertSame('failed', $row->status);

        $failed = $this->pdo->query("SELECT * FROM failed_jobs")->fetchAll(PDO::FETCH_OBJ);
        $this->assertCount(1, $failed);
        $this->assertStringContainsString('Visibility timeout', $failed[0]->last_error);
    }

    // ── Claim token — the stale worker case ────────────────

    public function testClaimTokenPreventsStaleWorkerFromMarkingDone(): void
    {
        $this->queue->register('test_job', SuccessHandler::class);
        $jobId = $this->queue->push('test_job', ['x' => 1]);

        // Worker B has already claimed the job with a new token
        $this->pdo->exec(
            "UPDATE jobs
                SET status = 'processing',
                    locked_at = NOW(),
                    locked_by = 'worker-B',
                    claim_token = 'new-token-B',
                    attempts = 2
              WHERE id = {$jobId}"
        );

        // Worker A's stale token — pretend it just finished
        $staleJob = (object)[
            'id'           => $jobId,
            'job_type'     => 'test_job',
            'payload'      => '{}',
            'attempts'     => 1,
            'max_attempts' => 3,
            'claim_token'  => 'old-token-A',
        ];

        $reflection = new \ReflectionClass($this->worker);
        $method = $reflection->getMethod('markDone');
        $method->setAccessible(true);
        $method->invoke($this->worker, $staleJob);

        // The job should STILL be processing with worker-B's claim
        $row = $this->fetchJob($jobId);
        $this->assertSame('processing', $row->status);
        $this->assertSame('new-token-B', $row->claim_token);
        $this->assertSame('worker-B', $row->locked_by);
    }

    // ── Multiple workers ───────────────────────────────────

    public function testTwoWorkersClaimDifferentJobs(): void
    {
        $this->queue->register('test_job', SuccessHandler::class);

        $job1 = $this->queue->push('test_job', ['n' => 1]);
        $job2 = $this->queue->push('test_job', ['n' => 2]);

        $worker1 = new Worker($this->queue, ['worker_id' => 'worker-1']);
        $worker2 = new Worker($this->queue, ['worker_id' => 'worker-2']);

        $worker1->processOne();
        $worker2->processOne();

        $row1 = $this->fetchJob($job1);
        $row2 = $this->fetchJob($job2);

        $this->assertSame('done', $row1->status);
        $this->assertSame('done', $row2->status);
        $this->assertSame(1, (int)$row1->attempts);
        $this->assertSame(1, (int)$row2->attempts);
    }

    // ── Helper ─────────────────────────────────────────────

    private function fetchJob(int $id): object
    {
        $stmt = $this->pdo->prepare('SELECT * FROM jobs WHERE id = ?');
        $stmt->execute([$id]);
        return $stmt->fetch(PDO::FETCH_OBJ);
    }
}

final class SuccessHandler implements JobHandler
{
    public static ?array $lastPayload = null;
    public static ?int $lastJobId = null;

    public function handle(array $payload, int $jobId): void
    {
        self::$lastPayload = $payload;
        self::$lastJobId = $jobId;
    }
}

final class FailingHandler implements JobHandler
{
    public function handle(array $payload, int $jobId): void
    {
        throw new \RuntimeException('Handler failed for job ' . $jobId);
    }
}