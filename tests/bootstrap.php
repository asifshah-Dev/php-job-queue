<?php

declare(strict_types=1);

/**
 * Test bootstrap.
 *
 * - Creates the `jobqueue_test` database if it doesn't exist.
 * - Loads the Composer autoloader.
 * - Returns a helper to connect to the test database.
 */

require __DIR__ . '/../vendor/autoload.php';

/**
 * Get a PDO connection to the test database.
 *
 * The database is created on first use. Tables are *not* created here —
 * tests call `$queue->install()` to set up the schema.
 */
function test_pdo(): PDO
{
    static $pdo = null;

    if ($pdo instanceof PDO) {
        return $pdo;
    }

    // Connect without a database first — so we can create it.
    $admin = new PDO(
        'mysql:host=127.0.0.1',
        'root',
        '',
        [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]
    );

    $admin->exec(
        'CREATE DATABASE IF NOT EXISTS `jobqueue_test` '
        . 'CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci'
    );

    $pdo = new PDO(
        'mysql:host=127.0.0.1;dbname=jobqueue_test',
        'root',
        '',
        [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]
    );

    return $pdo;
}

/**
 * Clean the jobs and failed_jobs tables — call this in setUp().
 */
function test_clean_tables(PDO $pdo): void
{
    $pdo->exec('DELETE FROM jobs');
    $pdo->exec('DELETE FROM failed_jobs');
    $pdo->exec('ALTER TABLE jobs AUTO_INCREMENT = 1');
    $pdo->exec('ALTER TABLE failed_jobs AUTO_INCREMENT = 1');
}