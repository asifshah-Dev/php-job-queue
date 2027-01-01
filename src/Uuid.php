<?php

declare(strict_types=1);

namespace AsifShah\JobQueue;

/**
 * Generates UUID v4 values.
 *
 * Used internally for claim tokens. A claim token is a unique value written
 * to the job row when a worker claims it. Completion and failure updates
 * must match that token, so a slow worker whose job was reclaimed by another
 * worker cannot overwrite the newer claim.
 */
final class Uuid
{
    /**
     * Generate a random UUID v4.
     *
     * Format: xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx
     * where x is any hexadecimal digit and y is one of 8, 9, A, or B.
     */
    public static function v4(): string
    {
        $data = random_bytes(16);

        // Set version to 4 (0100 in the high nibble of byte 6).
        $data[6] = chr(ord($data[6]) & 0x0f | 0x40);

        // Set variant to RFC 4122 (10xx in the high bits of byte 8).
        $data[8] = chr(ord($data[8]) & 0x3f | 0x80);

        return vsprintf('%s%s-%s-%s-%s-%s%s%s', str_split(bin2hex($data), 4));
    }
}