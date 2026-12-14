<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Security;

use PHPUnit\Framework\TestCase;

/**
 * Regression guard for issue #269 (GRPC-10): raw user keys must never be
 * interpolated into an exception message.
 *
 * The issue asked for a static-analysis rule (PHPCS/PHPStan) so the sites
 * cannot regress. Writing a custom PHPStan/PHPCS extension for this is out of
 * proportion, so this test is the pragmatic stand-in: it tokenises every
 * src/Client file, finds `sprintf()` calls and double-quoted interpolated
 * strings whose message mentions a key and fails unless the call also contains
 * a redaction invocation — `KeyRedactor::redact()` or
 * `$this->keyRedactor->redactKey()` (issue #811) — (or interpolates a redacted variable
 * rather than a key variable).
 *
 * Scanning the sprintf argument list (rather than a regex over the raw text)
 * makes the check robust against the message's quoting and against the raw
 * key being passed to a *different* constructor argument (e.g.
 * `RetryBudgetExhaustedException(..., rawKey: $key)`, which is intentional and
 * must not be flagged). A raw key argument next to a redacted one still
 * counts (issue #811 review). Known limits, accepted deliberately: a key
 * message built by concatenation (`'failed for key ' . $key`) and phrasings
 * without a marker are outside the scan; no call site does either today.
 */
class ExceptionMessageRedactionGuardTest extends TestCase
{
    /**
     * Message fragments that interpolate key *material* (as opposed to the
     * word "key" in a generic message such as "Batch keys must be strings").
     *
     * @var list<string>
     */
    private const KEY_MESSAGE_MARKERS = ['for key', 'locked key'];

    public function testNoRawKeyInterpolationInExceptionMessages(): void
    {
        $violations = [];

        foreach ($this->phpFilesUnder(__DIR__ . '/../../../src/Client') as $file) {
            $contents = file_get_contents($file);
            self::assertNotFalse($contents, "Unable to read {$file}");

            $missing = $this->sprintfKeyMessagesMissingRedaction($contents);
            if ($missing > 0) {
                $violations[] = sprintf('%s: %d unredacted key message(s)', $file, $missing);
            }
        }

        self::assertSame(
            [],
            $violations,
            "Raw key interpolated into an exception message:\n" . implode("\n", $violations),
        );
    }

    public function testNoRawKeyInterpolationInStringLiterals(): void
    {
        $violations = [];

        foreach ($this->phpFilesUnder(__DIR__ . '/../../../src/Client') as $file) {
            $contents = file_get_contents($file);
            self::assertNotFalse($contents, "Unable to read {$file}");

            $missing = $this->interpolatedKeyMessagesMissingRedaction($contents);
            if ($missing > 0) {
                $violations[] = sprintf('%s: %d unredacted key message(s)', $file, $missing);
            }
        }

        self::assertSame(
            [],
            $violations,
            "Raw key interpolated into an exception message:\n" . implode("\n", $violations),
        );
    }

    /**
     * The guard must stay effective: a key variable in a key-bearing string is
     * a violation, a redacted variable is not, and a non-key string (the
     * options-array key in ConnectionFactory) is out of scope.
     */
    public function testStringInterpolationGuardRecognisesRawAndRedactedKeys(): void
    {
        $detect = new \ReflectionMethod(self::class, 'interpolatedKeyMessagesMissingRedaction');

        self::assertSame(
            1,
            $detect->invoke($this, '<?php throw new \RuntimeException("failed for key {$key}");'),
        );
        self::assertSame(
            0,
            $detect->invoke($this, '<?php throw new \RuntimeException("failed for key {$redacted}");'),
        );
        self::assertSame(
            0,
            $detect->invoke($this, '<?php throw new \RuntimeException("options[\'{$key}\'] is invalid");'),
        );

        // Issue #811: the instance seam `$this->keyRedactor->redactKey($key)`
        // is a redaction too, in both detectors.
        self::assertSame(
            0,
            $detect->invoke($this, '<?php throw new \RuntimeException("failed for key {$this->keyRedactor->redactKey($key)}");'),
        );
        $detectSprintf = new \ReflectionMethod(self::class, 'sprintfKeyMessagesMissingRedaction');
        self::assertSame(
            0,
            $detectSprintf->invoke($this, '<?php throw new \RuntimeException(sprintf("failed for key %s", $this->keyRedactor->redactKey($key)));'),
        );
        self::assertSame(
            1,
            $detectSprintf->invoke($this, '<?php throw new \RuntimeException(sprintf("failed for key %s", $key));'),
        );
        // The static form redacts too: its $key argument is inside the call.
        self::assertSame(
            0,
            $detectSprintf->invoke($this, '<?php throw new \RuntimeException(sprintf("failed for key %s", KeyRedactor::redact($key)));'),
        );
        // One redacted argument must not mask a raw key next to it.
        self::assertSame(
            1,
            $detectSprintf->invoke($this, '<?php throw new \RuntimeException(sprintf("failed for key %s %s", $key, $this->keyRedactor->redactKey($other)));'),
        );
    }

    /**
     * Number of `sprintf()` calls in the source that carry a key-bearing
     * message but no redaction invocation (`KeyRedactor::redact()` or
     * `redactKey()`) in their argument list.
     */
    private function sprintfKeyMessagesMissingRedaction(string $code): int
    {
        $tokens = token_get_all($code);
        $count = count($tokens);
        $missing = 0;

        for ($i = 0; $i < $count; $i++) {
            $token = $tokens[$i];
            if (
                !is_array($token)
                || $token[0] !== T_STRING
                || strtolower($token[1]) !== 'sprintf'
            ) {
                continue;
            }

            // Move past optional whitespace/comments to the opening paren.
            $j = $i + 1;
            while (
                $j < $count
                && is_array($tokens[$j])
                && ($tokens[$j][0] === T_WHITESPACE || $tokens[$j][0] === T_COMMENT)
            ) {
                $j++;
            }
            if ($j >= $count || $tokens[$j] !== '(') {
                continue;
            }

            $hasKeyMessage = false;
            $hasRedaction = false;
            $hasRawKeyArg = false;
            $redactDepth = 0;
            $pendingRedactCall = false;
            $depth = 0;

            for ($k = $j; $k < $count; $k++) {
                $current = $tokens[$k];

                if ($current === '(') {
                    $depth++;
                    if ($pendingRedactCall) {
                        $redactDepth = 1;
                        $pendingRedactCall = false;
                    } elseif ($redactDepth > 0) {
                        $redactDepth++;
                    }
                    continue;
                }
                if ($current === ')') {
                    if ($redactDepth > 0) {
                        $redactDepth--;
                    }
                    $depth--;
                    if ($depth === 0) {
                        break;
                    }
                    continue;
                }
                if (!is_array($current)) {
                    continue;
                }
                if ($redactDepth === 0 && $current[0] === T_VARIABLE && $this->isRawKeyVariable($current[1])) {
                    $hasRawKeyArg = true;
                }

                if ($current[0] === T_CONSTANT_ENCAPSED_STRING) {
                    foreach (self::KEY_MESSAGE_MARKERS as $marker) {
                        if (str_contains($current[1], $marker)) {
                            $hasKeyMessage = true;
                            break;
                        }
                    }
                }
                if (
                    $current[0] === T_STRING
                    && ($current[1] === 'KeyRedactor' || $current[1] === 'redactKey')
                ) {
                    $hasRedaction = true;
                    if ($current[1] === 'redactKey') {
                        $pendingRedactCall = true;
                    }
                }
                // The static form `KeyRedactor::redact($key)` redacts too
                // (issue #811 review): its argument is inside the redaction
                // call, not a raw key argument.
                if ($current[0] === T_STRING && $current[1] === 'redact') {
                    $pendingRedactCall = true;
                }
            }

            // A raw key argument still counts when another argument is
            // redacted: one redactKey() call must not mask a raw $key
            // passed next to it (issue #811 review).
            if ($hasKeyMessage && (!$hasRedaction || $hasRawKeyArg)) {
                $missing++;
            }
        }

        return $missing;
    }

    /**
     * Number of double-quoted interpolated strings in the source that carry a
     * key-bearing message and interpolate a key-like variable.
     */
    private function interpolatedKeyMessagesMissingRedaction(string $code): int
    {
        $tokens = token_get_all($code);
        $count = count($tokens);
        $missing = 0;

        for ($i = 0; $i < $count; $i++) {
            if ($tokens[$i] !== '"') {
                continue;
            }

            $hasKeyMessage = false;
            $hasKeyVariable = false;
            $redactDepth = 0;
            $pendingRedactCall = false;

            for ($j = $i + 1; $j < $count; $j++) {
                $current = $tokens[$j];
                if ($current === '"') {
                    break;
                }
                if ($pendingRedactCall && $current === '(') {
                    $redactDepth = 1;
                    $pendingRedactCall = false;
                    continue;
                }
                if ($redactDepth > 0 && $current === '(') {
                    $redactDepth++;
                    continue;
                }
                if ($redactDepth > 0 && $current === ')') {
                    $redactDepth--;
                    continue;
                }
                if (!is_array($current)) {
                    continue;
                }
                if ($current[0] === T_STRING && $current[1] === 'redactKey') {
                    $pendingRedactCall = true;
                    continue;
                }
                if ($redactDepth > 0) {
                    continue;
                }

                if ($current[0] === T_ENCAPSED_AND_WHITESPACE) {
                    foreach (self::KEY_MESSAGE_MARKERS as $marker) {
                        if (str_contains($current[1], $marker)) {
                            $hasKeyMessage = true;
                            break;
                        }
                    }
                }
                if ($current[0] === T_VARIABLE && $this->isKeyVariable($current[1])) {
                    $hasKeyVariable = true;
                }
            }

            if ($hasKeyMessage && $hasKeyVariable) {
                $missing++;
            }
        }

        return $missing;
    }

    /**
     * A sprintf argument variable holding raw key material: key-like,
     * but not the redactor itself (`$keyRedactor` holds the policy, not
     * a key).
     */
    private function isRawKeyVariable(string $name): bool
    {
        return $this->isKeyVariable($name)
            && stripos($name, 'redactor') === false
            && stripos($name, 'error') === false;
    }

    private function isKeyVariable(string $name): bool
    {
        return $name === '$k' || stripos($name, 'key') !== false;
    }

    /**
     * @return list<string>
     */
    private function phpFilesUnder(string $dir): array
    {
        $files = [];
        $iterator = new \RecursiveIteratorIterator(
            new \RecursiveDirectoryIterator($dir, \FilesystemIterator::SKIP_DOTS),
        );

        foreach ($iterator as $entry) {
            if ($entry instanceof \SplFileInfo && $entry->isFile() && $entry->getExtension() === 'php') {
                $files[] = $entry->getPathname();
            }
        }

        sort($files);

        return $files;
    }
}
