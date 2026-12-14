<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\Util;

use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use LogicException;

/**
 * Utility for redacting sensitive key data in log contexts.
 *
 * To prevent leakage of tenant IDs, user IDs, session tokens, etc. into
 * log aggregation, raw keys should never be logged directly. This class
 * replaces every non-empty key with a truncated keyed hash and the total
 * byte length.
 *
 * The digest is the first 16 hex characters of
 * `hash_hmac('sha256', $key, $salt)`. The salt is 32 random bytes generated
 * on first use unless configured, so the same key keeps the same token
 * within a process while different processes (or different salts) produce
 * different tokens. A configured salt must be at least
 * {@see MIN_SALT_BYTES} bytes; 32 random bytes (for example the 64 hex
 * characters returned by {@see generateSalt()}) are recommended. The token
 * contains no part of the key, including for keys of 8 bytes or fewer:
 * recovering a key requires guessing it against the secret salt.
 *
 * Integrators can replace this redactor with a custom implementation by
 * passing a callable to the constructor, by calling {@see configureRedactor()}
 * before the first key is redacted, or by passing any
 * {@see KeyRedactorInterface} implementation to a client (issue #811).
 *
 * ## Example output
 *
 * - `key_a` (5 bytes)     → `#3c469e9d6c5875d3 (5 bytes)`
 * - an 8-byte binary key  → `#7c9e2b41f8a0d635 (8 bytes)`
 * - an empty key (default redactor) → `"" (0 bytes)`
 *
 * The examples show the shape only: the digest depends on the salt, so it
 * is not a fixed value for a given key. With the default redactor an empty
 * key has no content to hash and keeps the readable `"" (0 bytes)` form; a
 * custom redactor receives the empty string like any other key.
 *
 * Each instance is one-shot: both {@see configureRedactor()} and
 * {@see configureSalt()} throw a {@see LogicException} after the first
 * {@see redactKey()} call on that instance, so running code cannot silently
 * replace the redactor or change the salt once log correlation depends on
 * them. The process-global instance behind the static API is available as
 * {@see shared()}.
 */
final class KeyRedactor implements KeyRedactorInterface
{
    /**
     * Minimum length, in bytes, of a caller-supplied salt.
     *
     * A shorter salt makes the keyed hash cheap to attack: an attacker who can
     * try every possible short salt recovers the key. A one-byte salt has only
     * 256 candidates, which is no protection at all for the short tenant, user
     * and session identifiers this redactor protects.
     */
    public const MIN_SALT_BYTES = 16;

    private const DIGEST_HEX_LENGTH = 16;

    private const SALT_BYTES = 32;

    private static ?KeyRedactor $sharedInstance = null;

    /** @var (callable(string): string)|null */
    private $customRedactor;

    private ?string $salt;

    private bool $used = false;

    /**
     * @param (callable(string): string)|null $customRedactor
     *
     * @throws InvalidArgumentException when the salt is shorter than
     *                                  {@see MIN_SALT_BYTES} bytes
     */
    public function __construct(?callable $customRedactor = null, ?string $salt = null)
    {
        if ($salt !== null && strlen($salt) < self::MIN_SALT_BYTES) {
            throw new InvalidArgumentException(sprintf(
                'The key redaction salt must be at least %d bytes (128 bits), got %d',
                self::MIN_SALT_BYTES,
                strlen($salt),
            ));
        }

        $this->customRedactor = $customRedactor;
        $this->salt = $salt;
    }

    /**
     * The process-global instance behind the static API.
     */
    public static function shared(): KeyRedactor
    {
        return self::$sharedInstance ??= new self();
    }

    /**
     * Redact a raw key using the process-global instance.
     *
     * @see redactKey()
     */
    public static function redact(string $key): string
    {
        return self::shared()->redactKey($key);
    }

    /**
     * Set a custom redaction callable on the process-global instance.
     *
     * @param (callable(string): string)|null $callable
     *
     * @see configureRedactor()
     */
    public static function setRedactor(?callable $callable): void
    {
        self::shared()->configureRedactor($callable);
    }

    /**
     * Set the salt of the process-global instance.
     *
     * @see configureSalt()
     */
    public static function setSalt(?string $salt): void
    {
        self::shared()->configureSalt($salt);
    }

    /**
     * Set a custom redaction callable.
     *
     * The callable receives the raw key string and must return the redacted
     * representation. It must be installed before the first key is redacted
     * on this instance; once {@see redactKey()} has run, this method throws
     * a {@see LogicException} so a debug helper or a dependency cannot
     * silently disable redaction for the rest of the process. A custom
     * redactor that throws still counts as the first use: the instance
     * cannot install a replacement afterwards.
     *
     * @param (callable(string): string)|null $callable
     */
    public function configureRedactor(?callable $callable): void
    {
        if ($this->used) {
            throw new LogicException(
                'KeyRedactor::setRedactor() must be called before the first KeyRedactor::redact() call',
            );
        }

        $this->customRedactor = $callable;
    }

    /**
     * Set the salt used by the default redactor of this instance.
     *
     * A `null` salt (the default) makes the redactor generate 32 random bytes
     * on first use, so tokens are stable within the instance but differ
     * between instances with different salts. Configure a high-entropy fixed
     * salt when tokens must be comparable across processes or restarts;
     * {@see generateSalt()} returns a suitable random value. A configured
     * salt must be at least {@see MIN_SALT_BYTES} bytes: a shorter one is
     * rejected with {@see InvalidArgumentException}, because it makes the
     * keyed hash cheap to attack — the empty string would turn it into an
     * unkeyed one. 32 random bytes remain the recommendation.
     *
     * Like {@see configureRedactor()}, this method is one-shot: it throws a
     * {@see LogicException} once a key has been redacted on this instance,
     * because changing the salt afterwards would break the correlation the
     * token exists for.
     *
     * @throws InvalidArgumentException when the salt is shorter than
     *                                  {@see MIN_SALT_BYTES} bytes
     */
    public function configureSalt(?string $salt): void
    {
        if ($this->used) {
            throw new LogicException(
                'KeyRedactor::setSalt() must be called before the first KeyRedactor::redact() call',
            );
        }

        if ($salt === null) {
            $this->salt = null;

            return;
        }

        if (strlen($salt) < self::MIN_SALT_BYTES) {
            throw new InvalidArgumentException(sprintf(
                'The key redaction salt must be at least %d bytes (128 bits), got %d',
                self::MIN_SALT_BYTES,
                strlen($salt),
            ));
        }

        $this->salt = $salt;
    }

    /**
     * Generate a random salt suitable for a {@see KeyRedactor} instance.
     *
     * Returns {@see SALT_BYTES} random bytes encoded as hex — a 64-character
     * string, above the {@see MIN_SALT_BYTES} minimum. Store the value in an
     * environment variable or a secret store and pass it to the constructor
     * (or to `setSalt()`) at bootstrap so tokens stay comparable across
     * processes.
     *
     * @throws \Random\RandomException when the platform CSPRNG fails
     */
    public static function generateSalt(): string
    {
        return bin2hex(random_bytes(self::SALT_BYTES));
    }

    /**
     * Redact a raw key for safe logging.
     *
     * Returns a string like `#3c469e9d6c5875d3 (5 bytes)` – the first 16 hex
     * characters of the keyed SHA-256 digest, followed by the total length of
     * the key in bytes. The digest depends on the salt (see
     * {@see configureSalt()}), so the same key produces the same token within an
     * instance and different tokens across instances with different salts.
     *
     * An empty key has no content to hash; with the default redactor it
     * returns `"" (0 bytes)`. A custom redactor receives it like any other
     * key.
     *
     * If a custom redactor is configured, it is invoked instead.
     */
    public function redactKey(string $key): string
    {
        $this->used = true;

        if ($this->customRedactor !== null) {
            return ($this->customRedactor)($key);
        }

        $len = strlen($key);

        if ($len === 0) {
            return '"" (0 bytes)';
        }

        $digest = substr(hash_hmac('sha256', $key, $this->salt()), 0, self::DIGEST_HEX_LENGTH);

        return sprintf('#%s (%d bytes)', $digest, $len);
    }

    private function salt(): string
    {
        $this->salt ??= random_bytes(self::SALT_BYTES);

        return $this->salt;
    }
}
