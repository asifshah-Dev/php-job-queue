-- PHP Job Queue — schema
-- MySQL 8.0+ — uses FOR UPDATE SKIP LOCKED

-- The queue itself — one row per job.
CREATE TABLE IF NOT EXISTS `jobs` (
  `id`            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  `job_type`      VARCHAR(64)      NOT NULL,
  `payload`       JSON             NOT NULL,
  `priority`      TINYINT UNSIGNED NOT NULL DEFAULT 5,
  `status`        ENUM('pending','processing','done','failed') NOT NULL DEFAULT 'pending',
  `attempts`      TINYINT UNSIGNED NOT NULL DEFAULT 0,
  `max_attempts`  TINYINT UNSIGNED NOT NULL DEFAULT 3,
  `available_at`  DATETIME         NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `locked_at`     DATETIME         NULL,
  `locked_by`     VARCHAR(64)      NULL,
  `claim_token`   CHAR(36)         NULL,
  `last_error`    TEXT             NULL,
  `created_at`    DATETIME         NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `updated_at`    DATETIME         NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  INDEX `idx_claim`   (`status`, `priority`, `available_at`, `id`),
  INDEX `idx_reclaim` (`status`, `locked_at`),
  INDEX `idx_type`    (`job_type`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Dead-letter queue — jobs that exhausted their attempts, or were invalid.
CREATE TABLE IF NOT EXISTS `failed_jobs` (
  `id`            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  `job_type`      VARCHAR(64)      NOT NULL,
  `payload`       JSON             NOT NULL,
  `attempts`      TINYINT UNSIGNED NOT NULL,
  `last_error`    TEXT             NULL,
  `failed_at`     DATETIME         NOT NULL DEFAULT CURRENT_TIMESTAMP,
  INDEX `idx_failed_at` (`failed_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;