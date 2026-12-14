<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\Util;

/**
 * Redacts a raw key for safe logging (issue #811).
 *
 * The seam that lets tests and embedders scope a redaction policy to one
 * client instead of the process: clients, caches and executors accept an
 * implementation through their constructors and default to
 * {@see KeyRedactor::shared()}, the process-global instance behind the
 * static `KeyRedactor::redact()` / `setRedactor()` / `setSalt()` API, so
 * existing users see no behaviour change.
 */
interface KeyRedactorInterface
{
    /**
     * Return the redacted representation of a raw key.
     */
    public function redactKey(string $key): string;
}
