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
 * counts (issue #811 review). Concatenation chains and heredoc
 * interpolation are scanned too (issue #903). Accepted limit: phrasings
 * without a marker, and a marker literal assembled in a different
 * statement than the concatenation, stay outside the scan.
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
     * Issue #903: concatenation chains are scanned like sprintf calls; a
     * redaction elsewhere in the chain must not mask a raw key.
     */
    public function testNoRawKeyConcatenationInExceptionMessages(): void
    {
        $violations = [];

        foreach ($this->phpFilesUnder(__DIR__ . '/../../../src/Client') as $file) {
            $contents = file_get_contents($file);
            self::assertNotFalse($contents, "Unable to read {$file}");

            $missing = $this->concatenatedKeyMessagesMissingRedaction($contents);
            if ($missing > 0) {
                $violations[] = sprintf('%s: %d unredacted key message(s)', $file, $missing);
            }
        }

        self::assertSame(
            [],
            $violations,
            "Raw key concatenated into an exception message:\n" . implode("\n", $violations),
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
     * Issue #903: the concatenation and heredoc detectors must flag a raw
     * key and stay quiet on the redacted, marker-free and key-free forms.
     */
    public function testConcatAndHeredocGuardsRecogniseRawAndRedactedKeys(): void
    {
        $detectConcat = new \ReflectionMethod(self::class, 'concatenatedKeyMessagesMissingRedaction');
        $detectInterpolated = new \ReflectionMethod(self::class, 'interpolatedKeyMessagesMissingRedaction');

        // Concatenation: raw key flagged, both redaction forms quiet.
        self::assertSame(
            1,
            $detectConcat->invoke($this, '<?php throw new \\RuntimeException(\'failed for key \' . $key);'),
        );
        self::assertSame(
            0,
            $detectConcat->invoke($this, '<?php throw new \\RuntimeException(\'failed for key \' . $this->keyRedactor->redactKey($key));'),
        );
        self::assertSame(
            0,
            $detectConcat->invoke($this, '<?php throw new \\RuntimeException(\'failed for key \' . KeyRedactor::redact($key));'),
        );
        // One redacted operand must not mask a raw key next to it.
        self::assertSame(
            1,
            $detectConcat->invoke($this, '<?php throw new \\RuntimeException(\'failed for key \' . $key . $this->keyRedactor->redactKey($other));'),
        );
        // Redacted first operand must not mask a later raw key either
        // (issue #903 review).
        self::assertSame(
            1,
            $detectConcat->invoke($this, '<?php throw new \RuntimeException(\'failed for key \' . $this->keyRedactor->redactKey($other) . $key);'),
        );
        // Boundary shapes: assignment, two-argument constructor and
        // return must all reach evaluation (issue #903 review).
        self::assertSame(
            1,
            $detectConcat->invoke($this, '<?php $m = \'failed for key \' . $key;'),
        );
        self::assertSame(
            1,
            $detectConcat->invoke($this, '<?php throw new \RuntimeException(\'failed for key \' . $key, $code);'),
        );
        self::assertSame(
            1,
            $detectConcat->invoke($this, '<?php function f(): string { return \'failed for key \' . $key; }'),
        );
        // Parenthesised ternary operand stays one chain (issue #903 review).
        self::assertSame(
            1,
            $detectConcat->invoke($this, '<?php throw new \RuntimeException(\'failed for key \' . ($x ? $key : $y));'),
        );
        // No marker literal, or no key variable: quiet.
        self::assertSame(
            0,
            $detectConcat->invoke($this, '<?php throw new \\RuntimeException(\'failed \' . $key);'),
        );
        self::assertSame(
            0,
            $detectConcat->invoke($this, '<?php throw new \\RuntimeException(\'failed for key \' . $name);'),
        );

        // Heredoc interpolation: raw key flagged, redacted form quiet.
        $heredocRaw = '<?php throw new \\RuntimeException(<<<TXT' . "\n"
            . 'failed for key {$key}' . "\n"
            . 'TXT);';
        self::assertSame(1, $detectInterpolated->invoke($this, $heredocRaw));

        $heredocRedacted = '<?php throw new \\RuntimeException(<<<TXT' . "\n"
            . 'failed for key {$this->keyRedactor->redactKey($key)}' . "\n"
            . 'TXT);';
        self::assertSame(0, $detectInterpolated->invoke($this, $heredocRedacted));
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
     * Number of double-quoted interpolated strings and heredocs in the
     * source that carry a key-bearing message and interpolate a key-like
     * variable (issue #903 added heredocs; token-wise they encase the
     * same T_ENCAPSED_AND_WHITESPACE / T_VARIABLE parts).
     */
    private function interpolatedKeyMessagesMissingRedaction(string $code): int
    {
        $tokens = token_get_all($code);
        $count = count($tokens);
        $missing = 0;

        for ($i = 0; $i < $count; $i++) {
            $start = $tokens[$i];
            $isDoubleQuoted = $start === '"';
            $isHeredoc = is_array($start) && $start[0] === T_START_HEREDOC;
            if (!$isDoubleQuoted && !$isHeredoc) {
                continue;
            }

            $span = [];
            for ($j = $i + 1; $j < $count; $j++) {
                $current = $tokens[$j];
                if ($isDoubleQuoted && $current === '"') {
                    break;
                }
                if ($isHeredoc && is_array($current) && $current[0] === T_END_HEREDOC) {
                    break;
                }
                $span[] = $current;
            }

            if ($this->interpolatedSpanHasRawKeyMessage($span)) {
                $missing++;
            }
            $i = $j;
        }

        return $missing;
    }

    /**
     * Whether one interpolated span (double-quoted string or heredoc)
     * carries a key-message marker and interpolates a key-like variable
     * outside any `redactKey()` call.
     *
     * @param list<array{int, string, int}|string> $span
     */
    private function interpolatedSpanHasRawKeyMessage(array $span): bool
    {
        $hasKeyMessage = false;
        $hasKeyVariable = false;
        $redactDepth = 0;
        $pendingRedactCall = false;

        foreach ($span as $current) {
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

        return $hasKeyMessage && $hasKeyVariable;
    }
    /**
     * Issue #903: the same check over concatenation chains
     * (`'failed for key ' . $key`). Token-level chain tracking: a stack
     * of buffers, one per bracket nesting level. Each buffer is a list
     * of segments; a segment whose tokens already produced a violation
     * is marked counted and excluded from later evaluations, so merging
     * a child buffer into its parent on close cannot recount the same
     * chain. Buffers are evaluated — and cleared — at statement and
     * argument boundaries (`;`, `,`, `=`, return/throw/echo, `=>`), at
     * their closing bracket, and at EOF; `?`/`:` only evaluate, so a
     * ternary operand (`'for key ' . ($x ? $key : $y)`) stays in one
     * chain. A chain counts when it carries a key-message marker
     * literal, a `.` operator, and a raw key variable outside any
     * redaction call — a redaction elsewhere in the chain does not mask
     * a raw key next to it, exactly like the sprintf detector.
     */
    private function concatenatedKeyMessagesMissingRedaction(string $code): int
    {
        $tokens = token_get_all($code);
        $missing = 0;
        // Stack of [opener, segments, hasConcat]; index 0 is the
        // top-level statement stream. A segment is [tokens, counted].
        $stack = [['', [], false]];

        $evaluateTop = static function (bool $clear) use (&$stack, &$missing): void {
            $top = count($stack) - 1;
            if ($stack[$top][2] && self::bufferHasRawKeyMessage($stack[$top][1])) {
                $missing++;
                foreach ($stack[$top][1] as $index => $segment) {
                    $stack[$top][1][$index][1] = true;
                }
            }
            if ($clear) {
                $stack[$top][1] = [];
                $stack[$top][2] = false;
            }
        };

        foreach ($tokens as $token) {
            $top = count($stack) - 1;

            if ($token === '(' || $token === '[') {
                self::appendToBuffer($stack[$top], $token);
                $stack[] = [$token, [], false];
                continue;
            }

            if (($token === ')' || $token === ']') && $top > 0) {
                self::appendToBuffer($stack[$top], $token);
                $evaluateTop(false);
                $child = array_pop($stack);
                // Merge the child segments (with their counted flags)
                // and the closer into the parent, preserving order.
                $parent = count($stack) - 1;
                foreach ($child[1] as $segment) {
                    $stack[$parent][1][] = $segment;
                }
                self::appendToBuffer($stack[$parent], $token);
                if ($child[2]) {
                    $stack[$parent][2] = true;
                }
                continue;
            }

            if (
                $token === ';' || $token === ',' || $token === '='
                || (is_array($token) && in_array($token[0], [T_RETURN, T_THROW, T_ECHO, T_PRINT, T_DOUBLE_ARROW], true))
            ) {
                $evaluateTop(true);
                continue;
            }

            if ($token === '?' || $token === ':') {
                $evaluateTop(false);
                self::appendToBuffer($stack[$top], $token);
                continue;
            }

            // The concatenation operator is a single-char token ('.'),
            // not a T_CONCAT array token (issue #903).
            if ($token === '.') {
                $stack[$top][2] = true;
            }

            self::appendToBuffer($stack[$top], $token);
        }

        foreach ($stack as $buffer) {
            if ($buffer[2] && self::bufferHasRawKeyMessage($buffer[1])) {
                $missing++;
            }
        }

        return $missing;
    }

    /**
     * Append a token to a buffer's last (uncounted) segment.
     *
     * @param array{string, list<array{list<array{int, string, int}|string>, bool}>, bool} $buffer
     * @param array{int, string, int}|string $token
     */
    private static function appendToBuffer(array &$buffer, array|string $token): void
    {
        $last = count($buffer[1]) - 1;
        if ($last < 0 || $buffer[1][$last][1]) {
            $buffer[1][] = [[$token], false];
            return;
        }
        $buffer[1][$last][0][] = $token;
    }

    /**
     * Whether one concatenation buffer carries a key-message marker and
     * a raw key variable outside any redaction call. Counted segments
     * (already reported at a lower nesting level) are excluded.
     *
     * @param list<array{list<array{int, string, int}|string>, bool}> $segments
     */
    private static function bufferHasRawKeyMessage(array $segments): bool
    {
        $hasKeyMessage = false;
        $hasRawKey = false;
        $redactDepth = 0;
        $pendingRedactCall = false;

        foreach ($segments as [$tokens, $counted]) {
            if ($counted) {
                continue;
            }
            foreach ($tokens as $current) {
                if ($current === '(') {
                    if ($pendingRedactCall) {
                        $redactDepth = 1;
                        $pendingRedactCall = false;
                    } elseif ($redactDepth > 0) {
                        $redactDepth++;
                    }
                    continue;
                }
                if ($current === ')' && $redactDepth > 0) {
                    $redactDepth--;
                    continue;
                }
                if (!is_array($current)) {
                    continue;
                }
                if ($current[0] === T_STRING && ($current[1] === 'redactKey' || $current[1] === 'redact')) {
                    $pendingRedactCall = true;
                    continue;
                }
                if ($redactDepth > 0) {
                    continue;
                }
                if ($current[0] === T_CONSTANT_ENCAPSED_STRING || $current[0] === T_ENCAPSED_AND_WHITESPACE) {
                    foreach (self::KEY_MESSAGE_MARKERS as $marker) {
                        if (str_contains($current[1], $marker)) {
                            $hasKeyMessage = true;
                            break;
                        }
                    }
                }
                if ($current[0] === T_VARIABLE && self::isRawKeyVariableName($current[1])) {
                    $hasRawKey = true;
                }
            }
        }

        return $hasKeyMessage && $hasRawKey;
    }
    /**
     * Static twin of {@see isRawKeyVariable()} for the buffer evaluator.
     */
    private static function isRawKeyVariableName(string $name): bool
    {
        return ($name === '$k' || stripos($name, 'key') !== false)
            && stripos($name, 'redactor') === false
            && stripos($name, 'error') === false;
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
