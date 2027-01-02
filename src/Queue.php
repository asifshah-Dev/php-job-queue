<?php

declare(strict_types=1);

namespace AsifShah\JobQueue;

use PDO;
use PDOException;
use RuntimeException;

/**
 * The producer side of the queue.
 */
final class Queue
{
    private PDO $pdo;
    private array $config;
    private array $handlers = [];

    public function __construct(PDO $pdo, array $config = [])
    {
        $this->pdo = $pdo;
        $this->pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
        $this->pdo->exec("SET time_zone = '+00:00'");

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

    public function getConfig(string $key, mixed $default = null): mixed
    {
        return $this->config[$key] ?? $default;
    }

    public function table(): string
    {
        return (string)$this->config['table'];
    }

    public function failedTable(): string
    {
        return (string)$this->config['failed_table'];
    }

    public function pdo(): PDO
    {
        return $this->pdo;
    }

    public function handlerFor(string $jobType): ?string
    {
        return $this->handlers[$jobType] ?? null;
    }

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

        foreach ($this->splitStatements($sql) as $statement) {
            $this->pdo->exec($statement);
        }
    }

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

    public function pushLater(string $jobType, array $payload, int $delay, array $options = []): int
    {
        if ($delay < 0) {
            throw new RuntimeException("Delay must be 0 or greater");
        }

        $options['delay'] = $delay;
        return $this->push($jobType, $payload, $options);
    }

    private function resolvePriority(array $options): int
    {
        $priority = (int)($options['priority'] ?? $this->config['default_priority']);

        if ($priority < 1 || $priority > 9) {
            throw new RuntimeException("Priority must be between 1 and 9, got: $priority");
        }

        return $priority;
    }

    private function resolveMaxAttempts(array $options): int
    {
        $maxAttempts = (int)($options['max_attempts'] ?? $this->config['default_max_attempts']);

        if ($maxAttempts < 1 || $maxAttempts > 255) {
            throw new RuntimeException(
                "max_attempts must be between 1 and 255, got: $maxAttempts"
            );
        }

        return $maxAttempts;
    }

    private function resolveDelay(array $options): int
    {
        $delay = (int)($options['delay'] ?? 0);

        if ($delay < 0) {
            throw new RuntimeException("Delay must be 0 or greater, got: $delay");
        }

        return $delay;
    }

    private function now(): string
    {
        return gmdate('Y-m-d H:i:s');
    }

    private function addSeconds(string $datetime, int $seconds): string
    {
        return gmdate('Y-m-d H:i:s', strtotime($datetime . ' UTC') + $seconds);
    }

    private function quoteIdentifier(string $name): string
    {
        return '`' . str_replace('`', '``', $name) . '`';
    }

    private function splitStatements(string $sql): array
    {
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