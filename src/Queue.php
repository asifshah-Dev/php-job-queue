<?php

declare(strict_types=1);

namespace AsifShah\JobQueue;

use PDO;
use PDOException;
use RuntimeException;

/**
 * The producer side of the queue.
 *
 * The queue is a MySQL table. `push()` inserts a job row. `pushLater()`
 * inserts a delayed job. `register()` associates a job type with a handler
 * class. `install()` creates the tables.
 *
 * The worker reads from the same table — see {@see Worker}.
 */
final class Queue
{
    /** @var PDO */
    private PDO $pdo;

    /** @var array<string, mixed> */
    private array $config;

    /** @var array<string, string> job type => handler class */
    private array $handlers = [];

    /**
     * @param PDO   $pdo
     * @param array $config  Options:
     *   - table:                name of the jobs table (default: 'jobs')
     *   - failed_table:         name of the failed jobs table (default: 'failed_jobs')
     *   - default_priority:     default priority 1-9 (default: 5)
     *   - default_max_attempts: default max attempts (default: 3)
     *   - visibility_timeout:   seconds before a stuck 'processing' job is re-queued (default: 300)
     *   - backoff_cap_minutes:  maximum backoff delay in minutes (default: 60)
     *   - sleep:                seconds to wait when the queue is empty (default: 1)
     */
    public function __construct(PDO $pdo, array $config = [])
    {
        $this->pdo = $pdo;
        $this->pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);

        $this->config = array_merge([
            'table'                => 'jobs',
            'failed_table'         => 'failed_jobs',
            'default_priority'     => 5,
            'default_max_attempts' => 3,
            'visibility_timeout'   => 300,
            'backoff_cap_minutes'  => 60,
            'sleep'                => 1,
        ], $config);
    }

    /**
     * Get a configuration value.
     *
     * @param string $key
     * @param mixed  $default
     * @return mixed
     */
    public function getConfig(string $key, mixed $default = null): mixed
    {
        return $this->config[$key] ?? $default;
    }

    /**
     * Get the configured table name for the jobs table.
     */
    public function table(): string
    {
        return (string)$this->config['table'];
    }

    /**
     * Get the configured table name for the failed jobs table.
     */
    public function failedTable(): string
    {
        return (string)$this->config['failed_table'];
    }

    /**
     * Access the underlying PDO connection.
     */
    public function pdo(): PDO
    {
        return $this->pdo;
    }

    /**
     * Get the registered handler for a job type.
     *
     * @return string|null  the handler class name, or null if not registered
     */
    public function handlerFor(string $jobType): ?string
    {
        return $this->handlers[$jobType] ?? null;
    }

    /**
     * Create the tables.
     *
     * Reads src/schema.sql and runs each statement. Safe to call multiple
     * times — the CREATE TABLE IF NOT EXISTS statements are idempotent.
     */
    public function install(): void
    {
        $schemaPath = __DIR__ . '/schema.sql';
        if (!is_file($schemaPath)) {
            throw new RuntimeException("Schema file not found: $schemaPath");
        }

        $sql = file_get_contents($schemaPath);
        if ($sql === false) {
            throw new RuntimeException("Could not read schema file: $schemaPath");
        }

        // Split on semicolons — run each statement separately.
        // (PDO::exec with multiple statements needs PDO::MYSQL_ATTR_MULTI_STATEMENTS.)
        foreach ($this->splitStatements($sql) as $statement) {
            $this->pdo->exec($statement);
        }
    }

    /**
     * Register a handler for a job type.
     *
     * @param string $jobType        The job type (e.g. 'send_email')
     * @param string $handlerClass   Fully-qualified class name implementing JobHandler
     */
    public function register(string $jobType, string $handlerClass): void
    {
        if (!class_exists($handlerClass)) {
            throw new RuntimeException("Handler class does not exist: $handlerClass");
        }

        if (!is_subclass_of($handlerClass, JobHandler::class)) {
            throw new RuntimeException(
                "Handler class must implement JobHandler: $handlerClass"
            );
        }

        $this->handlers[$jobType] = $handlerClass;
    }

    /**
     * Push a job to the queue.
     *
     * @param string $jobType   The type of job (e.g. 'send_email')
     * @param array  $payload   The job's data — will be JSON-encoded
     * @param array  $options   Optional overrides:
     *   - priority:      (default: config's default_priority)
     *   - max_attempts:  (default: config's default_max_attempts)
     *   - delay:         seconds to wait before available (default: 0)
     * @return int  The job ID
     */
    public function push(string $jobType, array $payload, array $options = []): int
    {
        $priority    = $this->resolvePriority($options);
        $maxAttempts = $this->resolveMaxAttempts($options);
        $delay       = $this->resolveDelay($options);

        $now = $this->now();
        $availableAt = $delay > 0
            ? $this->addSeconds($now, $delay)
            : $now;

        $table = $this->quoteIdentifier($this->table());
        $sql = "INSERT INTO $table
                    (job_type, payload, priority, status, attempts, max_attempts, available_at)
                VALUES
                    (:job_type, :payload, :priority, 'pending', 0, :max_attempts, :available_at)";

        $stmt = $this->pdo->prepare($sql);
        $stmt->execute([
            ':job_type'     => $jobType,
            ':payload'      => json_encode($payload, JSON_THROW_ON_ERROR),
            ':priority'     => $priority,
            ':max_attempts' => $maxAttempts,
            ':available_at' => $availableAt,
        ]);

        return (int)$this->pdo->lastInsertId();
    }

    /**
     * Push a delayed job.
     *
     * @param string $jobType
     * @param array  $payload
     * @param int    $delay     Seconds to wait before the job becomes available
     * @param array  $options
     * @return int
     */
    public function pushLater(string $jobType, array $payload, int $delay, array $options = []): int
    {
        if ($delay < 0) {
            throw new RuntimeException("Delay must be 0 or greater");
        }

        $options['delay'] = $delay;
        return $this->push($jobType, $payload, $options);
    }

    /**
     * Resolve the priority for a job.
     *
     * @param array $options
     * @return int
     */
    private function resolvePriority(array $options): int
    {
        $priority = $options['priority'] ?? $this->config['default_priority'];
        $priority = (int)$priority;

        if ($priority < 1 || $priority > 9) {
            throw new RuntimeException("Priority must be between 1 and 9, got: $priority");
        }

        return $priority;
    }

    /**
     * Resolve max_attempts for a job.
     *
     * @param array $options
     * @return int
     */
    private function resolveMaxAttempts(array $options): int
    {
        $maxAttempts = $options['max_attempts'] ?? $this->config['default_max_attempts'];
        $maxAttempts = (int)$maxAttempts;

        if ($maxAttempts < 1 || $maxAttempts > 255) {
            throw new RuntimeException(
                "max_attempts must be between 1 and 255, got: $maxAttempts"
            );
        }

        return $maxAttempts;
    }

    /**
     * Resolve delay for a job (in seconds).
     *
     * @param array $options
     * @return int
     */
    private function resolveDelay(array $options): int
    {
        $delay = $options['delay'] ?? 0;
        $delay = (int)$delay;

        if ($delay < 0) {
            throw new RuntimeException("Delay must be 0 or greater, got: $delay");
        }

        return $delay;
    }

    /**
     * Current time as a MySQL DATETIME string (UTC).
     */
    private function now(): string
    {
        return gmdate('Y-m-d H:i:s');
    }

    /**
     * Add seconds to a MySQL DATETIME string.
     */
    private function addSeconds(string $datetime, int $seconds): string
    {
        return gmdate('Y-m-d H:i:s', strtotime($datetime . ' UTC') + $seconds);
    }

    /**
     * Quote an identifier (table name) for use in SQL.
     *
     * The table name comes from configuration, not user input, but we quote it
     * anyway to be safe and to allow unusual table names.
     */
    private function quoteIdentifier(string $name): string
    {
        return '`' . str_replace('`', '``', $name) . '`';
    }

    /**
     * Split a SQL string into individual statements by semicolon.
     *
     * @param string $sql
     * @return string[]
     */
    private function splitStatements(string $sql): array
    {
        // Remove line comments starting with '--' to avoid splitting on
        // semicolons inside comments.
        $sql = preg_replace('/--[^\n]*/', '', $sql) ?? $sql;

        $statements = [];
        foreach (explode(';', $sql) as $statement) {
            $statement = trim($statement);
            if ($statement !== '') {
                $statements[] = $statement;
            }
        }

        return $statements;
    }
}