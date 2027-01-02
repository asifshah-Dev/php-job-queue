<?php

declare(strict_types=1);

namespace AsifShah\JobQueue\Tests;

use AsifShah\JobQueue\JobHandler;
use AsifShah\JobQueue\Queue;
use PDO;
use PHPUnit\Framework\TestCase;

/**
 * Tests for the Queue class — the producer API.
 */
final class QueueTest extends TestCase
{
    private PDO $pdo;
    private Queue $queue;

    protected function setUp(): void
    {
        $this->pdo = test_pdo();
        $this->queue = new Queue($this->pdo);
        $this->queue->install();
        test_clean_tables($this->pdo);
    }

    public function testInstallCreatesTables(): void
    {
        $tables = $this->pdo
            ->query("SHOW TABLES LIKE 'jobs'")
            ->fetchAll(PDO::FETCH_COLUMN);
        $this->assertNotEmpty($tables, 'jobs table should exist');

        $tables = $this->pdo
            ->query("SHOW TABLES LIKE 'failed_jobs'")
            ->fetchAll(PDO::FETCH_COLUMN);
        $this->assertNotEmpty($tables, 'failed_jobs table should exist');
    }

    public function testPushInsertsJobRow(): void
    {
        $jobId = $this->queue->push('send_email', [
            'to'      => 'user@example.com',
            'subject' => 'Welcome!',
        ]);

        $this->assertIsInt($jobId);
        $this->assertGreaterThan(0, $jobId);

        $row = $this->pdo
            ->query("SELECT * FROM jobs WHERE id = {$jobId}")
            ->fetch(PDO::FETCH_OBJ);

        $this->assertNotNull($row);
        $this->assertSame('send_email', $row->job_type);
        $this->assertSame('pending', $row->status);
        $this->assertSame(0, (int)$row->attempts);
        $this->assertSame(5, (int)$row->priority);
        $this->assertSame(3, (int)$row->max_attempts);

        $payload = json_decode($row->payload, true);
        $this->assertSame('user@example.com', $payload['to']);
        $this->assertSame('Welcome!', $payload['subject']);
    }

    public function testPushWithCustomPriority(): void
    {
        $jobId = $this->queue->push('urgent', ['x' => 1], ['priority' => 1]);

        $priority = $this->pdo
            ->query("SELECT priority FROM jobs WHERE id = {$jobId}")
            ->fetchColumn();

        $this->assertSame(1, (int)$priority);
    }

    public function testPushWithCustomMaxAttempts(): void
    {
        $jobId = $this->queue->push('job', ['x' => 1], ['max_attempts' => 5]);

        $max = $this->pdo
            ->query("SELECT max_attempts FROM jobs WHERE id = {$jobId}")
            ->fetchColumn();

        $this->assertSame(5, (int)$max);
    }

    public function testPushRejectsInvalidPriority(): void
    {
        $this->expectException(\RuntimeException::class);
        $this->queue->push('job', [], ['priority' => 10]);
    }

    public function testPushRejectsZeroPriority(): void
    {
        $this->expectException(\RuntimeException::class);
        $this->queue->push('job', [], ['priority' => 0]);
    }

    public function testPushLaterSetsFutureAvailableAt(): void
    {
        $jobId = $this->queue->pushLater('delayed', ['x' => 1], 3600);

        $availableAt = $this->pdo
            ->query("SELECT available_at FROM jobs WHERE id = {$jobId}")
            ->fetchColumn();

        $secondsFromNow = strtotime($availableAt) - time();
        $this->assertGreaterThan(3500, $secondsFromNow);
        $this->assertLessThan(3700, $secondsFromNow);
    }

    public function testPushLaterRejectsNegativeDelay(): void
    {
        $this->expectException(\RuntimeException::class);
        $this->queue->pushLater('job', [], -1);
    }

    public function testRegisterStoresHandler(): void
    {
        $this->queue->register('test_job', TestHandler::class);
        $handlerClass = $this->queue->handlerFor('test_job');

        $this->assertSame(TestHandler::class, $handlerClass);
    }

    public function testRegisterRejectsNonHandler(): void
    {
        $this->expectException(\RuntimeException::class);
        $this->queue->register('bad_job', \stdClass::class);
    }

    public function testRegisterRejectsMissingClass(): void
    {
        $this->expectException(\RuntimeException::class);
        $this->queue->register('missing', 'NonExistentClass');
    }

    public function testGetConfigReturnsDefault(): void
    {
        $this->assertSame(5, $this->queue->getConfig('default_priority'));
        $this->assertSame(3, $this->queue->getConfig('default_max_attempts'));
        $this->assertSame(300, $this->queue->getConfig('visibility_timeout'));
    }

    public function testGetConfigReturnsCustom(): void
    {
        $queue = new Queue($this->pdo, [
            'default_priority'     => 7,
            'default_max_attempts' => 5,
        ]);

        $this->assertSame(7, $queue->getConfig('default_priority'));
        $this->assertSame(5, $queue->getConfig('default_max_attempts'));
    }

    public function testTableAndFailedTableDefault(): void
    {
        $this->assertSame('jobs', $this->queue->table());
        $this->assertSame('failed_jobs', $this->queue->failedTable());
    }

    public function testInstallIsIdempotent(): void
    {
        // Calling install() twice should not error
        $this->queue->install();
        $this->queue->install();

        $this->assertTrue(true);   // no exception = pass
    }
}

/**
 * Test handler — for registration tests.
 */
final class TestHandler implements JobHandler
{
    public function handle(array $payload, int $jobId): void
    {
        // no-op
    }
}