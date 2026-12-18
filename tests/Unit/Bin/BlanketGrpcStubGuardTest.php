<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Bin;

use PHPUnit\Framework\TestCase;

/**
 * No blanket gRPC stub may answer every RPC with one response or one
 * exception (issue #794).
 *
 * `->method('call')->willReturn($response)` (and the `callAsync` twin,
 * the chained multiline forms, and blanket `willThrowException`) hands
 * the same outcome to whichever RPC the code under test happens to send,
 * so a test that claims a specific RPC still passes when a different one
 * is sent — the class of defect #352/#779 converted in `TransactionTest`
 * and #794 swept from the rest of the suite. Converted stubs name their
 * method: `willReturnCallback` + `match` with a `default => throw` arm.
 *
 * The scan reads whole stub statements (from `->method(...)` to the
 * terminating `;` outside strings, comments and nested brackets), so
 * semicolons inside `->with(...)` arguments or callback bodies do not
 * truncate a statement, and chained forms with intervening `->with(...)`
 * lines are seen. A stub is exempt when `->with(...)` pins the method
 * argument with a string literal in third position (arguments are split on
 * top-level commas only), when it uses `willReturnCallback` (bodies are
 * not inspected — a callback that ignores its `$method` argument escapes
 * by design), or when it uses `willReturnOnConsecutiveCalls` (tracked
 * separately by the issue).
 *
 * The one deliberate survivor is the `alwaysServerBusy()` helper in
 * `RetryDeadlineTest`, which throws for RawGet and RawPut alike and
 * carries its justification in its docblock; only that exact statement
 * inside the `alwaysServerBusy()` method body is allow-listed below.
 */
final class BlanketGrpcStubGuardTest extends TestCase
{
    private const TESTS_DIR = __DIR__ . '/../../';

    public function testNoBlanketGrpcStubRemainsInTheSuite(): void
    {
        $violations = [];

        foreach ($this->phpFiles(self::TESTS_DIR) as $file) {
            $relative = $this->relativePath($file);
            if ($relative === 'tests/Unit/Bin/BlanketGrpcStubGuardTest.php') {
                continue;
            }
            foreach ($this->findViolations((string) file_get_contents($file), $relative) as $line) {
                $violations[] = $relative . ':' . $line;
            }
        }

        self::assertSame([], $violations, 'Blanket gRPC stubs remain (issue #794): ' . implode('; ', $violations));
    }

    public function testGuardCatchesTheOldShapesAndOnlyThoseShapes(): void
    {
        $q = chr(39);

        $oldSingle = '$grpc->method(' . $q . 'call' . $q . ')->willReturn($r);';
        $oldChained = '$grpc->expects($this->once())->method(' . $q . 'call' . $q . ')->with($this->anything(), $this->anything(), $this->anything())->willReturn($r);';
        $oldThrow = '$grpc->method(' . $q . 'call' . $q . ')->willThrowException($e);';
        $pinned = '$grpc->method(' . $q . 'call' . $q . ')->with(addr, svc, ' . $q . 'Tso' . $q . ')->willReturn($r);';
        $callback = '$grpc->method(' . $q . 'call' . $q . ')->willReturnCallback(fn() => $r);';
        $consecutive = '$grpc->method(' . $q . 'call' . $q . ')->willReturnOnConsecutiveCalls($a, $b);';

        self::assertNotSame([], $this->findViolations($oldSingle, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($oldChained, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($oldThrow, 'tests/X.php'));
        self::assertSame([], $this->findViolations($pinned, 'tests/X.php'));
        self::assertSame([], $this->findViolations($callback, 'tests/X.php'));
        self::assertSame([], $this->findViolations($consecutive, 'tests/X.php'));

        $survivor = '$this->grpc->method(' . $q . 'call' . $q . ')->willThrowException(new TiKvException(' . $q . 'ServerIsBusy' . $q . '));';
        $inHelper = "class X
{
    private function alwaysServerBusy(): void
    {
        " . $survivor . "
    }
}";
        self::assertSame([], $this->findViolations($inHelper, 'tests/Unit/RawKv/RetryDeadlineTest.php'));
        self::assertNotSame([], $this->findViolations($survivor, 'tests/Unit/RawKv/RetryDeadlineTest.php'));
        self::assertNotSame([], $this->findViolations($inHelper, 'tests/Unit/X.php'));
    }

    public function testSemicolonInsideStringOrClosureDoesNotTruncateAStatement(): void
    {
        $q = chr(39);

        $inString = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, ' . $q . 'Tso;x' . $q . ')->willReturn($r);';
        $inClosure = '$grpc->method(' . $q . 'call' . $q . ')->with($this->callback(function ($m) { return true; }), $b, $c)->willReturn($r);';
        $interveningWith = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . '    ->with($this->anything(), $this->anything(), $this->anything())' . "\n"
            . '    ->willReturn($r);';

        self::assertNotSame([], $this->findViolations($inString, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($inClosure, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($interveningWith, 'tests/X.php'));
    }

    public function testSemicolonInsideHashCommentOrHeredocDoesNotTruncateAStatement(): void
    {
        $q = chr(39);

        $blanketHash = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . "    # keep; this comment\n"
            . '    ->with($this->anything(), $this->anything(), $this->anything())' . "\n"
            . '    ->willReturn($r);';
        $pinnedHash = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . '    ->with(addr, # keep; this, comment' . "\n"
            . '        svc, ' . $q . 'Tso' . $q . ")\n"
            . '    ->willReturn($r);';
        $blanketHeredoc = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . '    ->with($this->anything(), <<<TXT' . "\n"
            . ');' . "\n"
            . 'TXT, $c)' . "\n"
            . '    ->willReturn($r);';
        $pinnedHeredoc = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . '    ->with(addr, <<<TXT' . "\n"
            . ')(' . "\n"
            . 'TXT, ' . $q . 'Tso' . $q . ")\n"
            . '    ->willReturn($r);';
        $blanketNowdoc = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . "    ->with(\$this->anything(), <<<'TXT'\n"
            . ');' . "\n"
            . 'TXT, $c)' . "\n"
            . '    ->willReturn($r);';
        $pinnedNowdoc = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . "    ->with(addr, <<<'TXT'\n"
            . ')(' . "\n"
            . 'TXT, ' . $q . 'Tso' . $q . ")\n"
            . '    ->willReturn($r);';

        self::assertNotSame([], $this->findViolations($blanketHash, 'tests/X.php'));
        self::assertSame([], $this->findViolations($pinnedHash, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($blanketHeredoc, 'tests/X.php'));
        self::assertSame([], $this->findViolations($pinnedHeredoc, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($blanketNowdoc, 'tests/X.php'));
        self::assertSame([], $this->findViolations($pinnedNowdoc, 'tests/X.php'));
    }

    public function testWithArgumentsAreSplitOnTopLevelCommasOnly(): void
    {
        $q = chr(39);

        // Old raw comma split shifted positions after a comma inside a string.
        $commaInStringBeforePinned = '$grpc->method(' . $q . 'call' . $q . ')->with(' . $q . 'a,b' . $q . ', svc, ' . $q . 'Tso' . $q . ')->willReturn($r);';
        self::assertSame([], $this->findViolations($commaInStringBeforePinned, 'tests/X.php'));

        // Old raw comma split matched the literal inside a nested call as third arg.
        $nestedCommaBeforeUnpinned = '$grpc->method(' . $q . 'call' . $q . ')->with($a, foo($x, ' . $q . 'y' . $q . '), $this->anything())->willReturn($r);';
        self::assertNotSame([], $this->findViolations($nestedCommaBeforeUnpinned, 'tests/X.php'));

        $multilinePinned = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . '    ->with(addr, svc, ' . $q . 'Tso' . $q . ")\n"
            . '    ->willReturn($r);';
        self::assertSame([], $this->findViolations($multilinePinned, 'tests/X.php'));
    }

    public function testCommentContentInWithDoesNotChangeThePinnedMethodExemption(): void
    {
        $q = chr(39);

        $commaInComment = '$grpc->method(' . $q . 'call' . $q . ')->with($a, /* , $x */ $b, ' . $q . 'Tso' . $q . ')->willReturn($r);';
        self::assertSame([], $this->findViolations($commaInComment, 'tests/X.php'));

        $parenInComment = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, ' . $q . 'Tso' . $q . ' /* ) */ )->willReturn($r);';
        self::assertSame([], $this->findViolations($parenInComment, 'tests/X.php'));

        $lineComment = '$grpc->method(' . $q . 'call' . $q . ')->with(' . "\n"
            . '    $a, // , )' . "\n"
            . '    $b, ' . $q . 'Tso' . $q . "\n"
            . ')->willReturn($r);';
        self::assertSame([], $this->findViolations($lineComment, 'tests/X.php'));

        // The comma in the comment must not shift the third argument.
        $fakePinnedInComment = '$grpc->method(' . $q . 'call' . $q . ')->with($a /* , */ $b, ' . $q . 'Tso' . $q . ', $this->anything())->willReturn($r);';
        self::assertNotSame([], $this->findViolations($fakePinnedInComment, 'tests/X.php'));
    }

    public function testWithLookupSkipsStringsCommentsAndReadsEveryChainedWith(): void
    {
        $q = chr(39);

        $secondWithPins = '$grpc->method(' . $q . 'call' . $q . ')->with($this->anything(), $this->anything(), $this->anything())'
            . '->with($a, $b, ' . $q . 'Tso' . $q . ')->willReturn($r);';
        self::assertSame([], $this->findViolations($secondWithPins, 'tests/X.php'));

        $withInComment = '$grpc->method(' . $q . 'call' . $q . ') /* ->with(a, b, ' . $q . 'Tso' . $q . ') */ ->willReturn($r);';
        self::assertNotSame([], $this->findViolations($withInComment, 'tests/X.php'));

        $withInString = '$grpc->method(' . $q . 'call' . $q . ')->willReturn(' . $q . '->with(a, b, Tso)' . $q . ');';
        self::assertNotSame([], $this->findViolations($withInString, 'tests/X.php'));
    }

    public function testSurvivorAllowlistNamesOnlyTheHelperStatement(): void
    {
        $q = chr(39);

        $survivor = '$this->grpc->method(' . $q . 'call' . $q . ')->willThrowException(new TiKvException(' . $q . 'ServerIsBusy' . $q . '));';
        self::assertNotSame([], $this->findViolations($survivor, 'tests/Unit/RawKv/RetryDeadlineTest.php'));

        $otherBusy = '$this->grpc->method(' . $q . 'call' . $q . ')->willThrowException(new TiKvException(' . $q . 'ServerIsBusy' . $q . ', 1));';
        self::assertNotSame([], $this->findViolations($otherBusy, 'tests/Unit/RawKv/RetryDeadlineTest.php'));

        $otherException = '$this->grpc->method(' . $q . 'call' . $q . ')->willThrowException(new \RuntimeException(' . $q . 'ServerIsBusy' . $q . '));';
        self::assertNotSame([], $this->findViolations($otherException, 'tests/Unit/RawKv/RetryDeadlineTest.php'));
    }

    public function testSameStatementOutsideAlwaysServerBusyIsNotExempt(): void
    {
        $q = chr(39);
        $statement = '$this->grpc->method(' . $q . 'call' . $q . ')->willThrowException(new TiKvException(' . $q . 'ServerIsBusy' . $q . '));';
        $source = "class X
{
    private function alwaysServerBusy(): void
    {
        " . $statement . "
    }

    public function other(): void
    {
        " . $statement . "
    }
}";

        self::assertSame([10], $this->findViolations($source, 'tests/Unit/RawKv/RetryDeadlineTest.php'));
    }

    /** @return list<int> 1-based line numbers of blanket stub statements */
    private function findViolations(string $content, string $relativePath): array
    {
        $lines = [];

        if (preg_match_all("/->method\(\s*['\"]call(?:Async)?['\"]\s*\)/", $content, $matches, PREG_OFFSET_CAPTURE) === false
            || $matches[0] === []) {
            return $lines;
        }

        foreach ($matches[0] as [, $offset]) {
            $end = $this->statementEnd($content, $offset);
            if ($end === null) {
                continue;
            }
            $statement = substr($content, $offset, $end - $offset);
            if ($this->isBlanketStatement($statement, $relativePath, $content, $offset)) {
                $lines[] = substr_count(substr($content, 0, $offset), "\n") + 1;
            }
        }

        return $lines;
    }

    /**
     * Offset of the terminating semicolon, skipping strings, comments and
     * nested brackets so that a ';' inside an argument or body does not
     * cut the statement short.
     */
    private function statementEnd(string $content, int $offset): ?int
    {
        $length = strlen($content);
        $depth = 0;
        $quote = null;

        for ($i = $offset; $i < $length; $i++) {
            $char = $content[$i];
            if ($quote !== null) {
                if ($char === '\\') {
                    $i++;
                    continue;
                }
                if ($char === $quote) {
                    $quote = null;
                }
                continue;
            }
            if ($char === "'" || $char === '"') {
                $quote = $char;
                continue;
            }
            $skipped = $this->skipCommentOrHeredoc($content, $i);
            if ($skipped === null) {
                return null;
            }
            if ($skipped !== false) {
                $i = $skipped;
                continue;
            }
            if (in_array($char, ['(', '[', '{'], true)) {
                $depth++;
                continue;
            }
            if (in_array($char, [')', ']', '}'], true)) {
                $depth--;
                continue;
            }
            if ($char === ';' && $depth === 0) {
                return $i;
            }
        }

        return null;
    }

    /**
     * Last offset of a comment or heredoc/nowdoc started at $offset, false when
     * no comment or heredoc starts there, or null when it is unterminated.
     */
    private function skipCommentOrHeredoc(string $content, int $offset): int|false|null
    {
        $length = strlen($content);
        $char = $content[$offset];

        if ($char === '/' && $offset + 1 < $length) {
            $next = $content[$offset + 1];
            if ($next === '/') {
                $newline = strpos($content, "\n", $offset);
                return $newline === false ? null : $newline;
            }
            if ($next === '*') {
                $close = strpos($content, '*/', $offset + 2);
                return $close === false ? null : $close + 1;
            }
        }

        if ($char === '#' && ($offset + 1 >= $length || $content[$offset + 1] !== '[')) {
            $newline = strpos($content, "\n", $offset);
            return $newline === false ? null : $newline;
        }

        if ($char === '<' && substr($content, $offset, 3) === '<<<'
            && preg_match('/<<<[ \t]*(?:(["\'])([A-Za-z_][A-Za-z0-9_]*)\1|([A-Za-z_][A-Za-z0-9_]*))[ \t]*\r?\n/', $content, $match, PREG_OFFSET_CAPTURE, $offset) === 1
            && $match[0][1] === $offset
        ) {
            $label = $match[2][0] !== '' ? $match[2][0] : $match[3][0];
            $bodyStart = $offset + strlen($match[0][0]);
            $close = preg_match(
                '/\n[ \t]*' . preg_quote($label, '/') . '(?![A-Za-z0-9_])/',
                $content,
                $closeMatch,
                PREG_OFFSET_CAPTURE,
                $bodyStart - 1,
            );
            if ($close !== 1) {
                return null;
            }

            return $closeMatch[0][1] + strlen($closeMatch[0][0]) - 1;
        }

        return false;
    }

    private function isBlanketStatement(string $statement, string $relativePath, string $content, int $offset): bool
    {
        $hasWillReturn = preg_match('/->willReturn\s*\(/', $statement) === 1;
        $hasThrow = str_contains($statement, '->willThrowException(');

        if (!$hasWillReturn && !$hasThrow) {
            return false;
        }

        if (str_contains($statement, '->with(') && $this->withPinsMethodLiteral($statement)) {
            return false;
        }

        return !$this->isAllowlistedSurvivor($relativePath, $statement, $content, $offset);
    }

    private function withPinsMethodLiteral(string $statement): bool
    {
        foreach ($this->withCallOffsets($statement) as $open) {
            $start = $open + strlen('->with(');
            $end = $this->matchingCloseParen($statement, $start);
            if ($end === null) {
                continue;
            }
            $args = $this->splitTopLevelArguments(substr($statement, $start, $end - $start));
            if (count($args) >= 3 && preg_match("/^(['\"])[A-Za-z]+\\1$/", trim($args[2])) === 1) {
                return true;
            }
        }

        return false;
    }

    /** @return list<int> offsets of every `->with(` outside strings and comments */
    private function withCallOffsets(string $statement): array
    {
        $offsets = [];
        $length = strlen($statement);
        $quote = null;

        for ($i = 0; $i < $length; $i++) {
            $char = $statement[$i];
            if ($quote !== null) {
                if ($char === '\\') {
                    $i++;
                    continue;
                }
                if ($char === $quote) {
                    $quote = null;
                }
                continue;
            }
            if ($char === "'" || $char === '"') {
                $quote = $char;
                continue;
            }
            if ($char === '/' && $i + 1 < $length) {
                $next = $statement[$i + 1];
                if ($next === '/') {
                    $newline = strpos($statement, "\n", $i);
                    if ($newline === false) {
                        break;
                    }
                    $i = $newline;
                    continue;
                }
                if ($next === '*') {
                    $close = strpos($statement, '*/', $i + 2);
                    if ($close === false) {
                        break;
                    }
                    $i = $close + 1;
                    continue;
                }
            }
            if (substr_compare($statement, '->with(', $i, 7) === 0) {
                $offsets[] = $i;
                $i += 6;
            }
        }

        return $offsets;
    }

    private function matchingCloseParen(string $text, int $offset): ?int
    {
        $length = strlen($text);
        $depth = 1;
        $quote = null;

        for ($i = $offset; $i < $length; $i++) {
            $char = $text[$i];
            if ($quote !== null) {
                if ($char === '\\') {
                    $i++;
                    continue;
                }
                if ($char === $quote) {
                    $quote = null;
                }
                continue;
            }
            if ($char === "'" || $char === '"') {
                $quote = $char;
                continue;
            }
            $skipped = $this->skipCommentOrHeredoc($text, $i);
            if ($skipped === null) {
                return null;
            }
            if ($skipped !== false) {
                $i = $skipped;
                continue;
            }
            if (in_array($char, ['(', '[', '{'], true)) {
                $depth++;
                continue;
            }
            if (in_array($char, [')', ']', '}'], true)) {
                $depth--;
                if ($depth === 0) {
                    return $i;
                }
            }
        }

        return null;
    }

    /** @return list<string> */
    private function splitTopLevelArguments(string $args): array
    {
        $result = [];
        $current = '';
        $depth = 0;
        $quote = null;
        $length = strlen($args);

        for ($i = 0; $i < $length; $i++) {
            $char = $args[$i];
            if ($quote !== null) {
                $current .= $char;
                if ($char === '\\' && $i + 1 < $length) {
                    $current .= $args[++$i];
                    continue;
                }
                if ($char === $quote) {
                    $quote = null;
                }
                continue;
            }
            if ($char === "'" || $char === '"') {
                $quote = $char;
                $current .= $char;
                continue;
            }
            $skipped = $this->skipCommentOrHeredoc($args, $i);
            if ($skipped === null) {
                break;
            }
            if ($skipped !== false) {
                $i = $skipped;
                $current .= ' ';
                continue;
            }
            if (in_array($char, ['(', '[', '{'], true)) {
                $depth++;
            } elseif (in_array($char, [')', ']', '}'], true)) {
                $depth--;
            } elseif ($char === ',' && $depth === 0) {
                $result[] = $current;
                $current = '';
                continue;
            }
            $current .= $char;
        }
        $result[] = $current;

        return $result;
    }

    private function isAllowlistedSurvivor(string $relativePath, string $statement, string $content, int $offset): bool
    {
        if ($relativePath !== 'tests/Unit/RawKv/RetryDeadlineTest.php'
            || trim($statement) !== '->method(\'call\')->willThrowException(new TiKvException(\'ServerIsBusy\'))') {
            return false;
        }
        $range = $this->methodBodyRange($content, 'alwaysServerBusy');

        return $range !== null && $offset >= $range[0] && $offset <= $range[1];
    }

    /** @return array{int, int}|null byte range of the method body braces */
    private function methodBodyRange(string $content, string $methodName): ?array
    {
        $pattern = '/\bfunction\s+' . preg_quote($methodName, '/') . '\s*\([^)]*\)\s*(?::\s*\w+\s*)?\{/';
        if (preg_match($pattern, $content, $match, PREG_OFFSET_CAPTURE) !== 1) {
            return null;
        }
        $open = $match[0][1] + strlen($match[0][0]) - 1;
        $length = strlen($content);
        $depth = 0;
        $quote = null;

        for ($i = $open; $i < $length; $i++) {
            $char = $content[$i];
            if ($quote !== null) {
                if ($char === '\\') {
                    $i++;
                    continue;
                }
                if ($char === $quote) {
                    $quote = null;
                }
                continue;
            }
            if ($char === "'" || $char === '"') {
                $quote = $char;
                continue;
            }
            $skipped = $this->skipCommentOrHeredoc($content, $i);
            if ($skipped === null) {
                return null;
            }
            if ($skipped !== false) {
                $i = $skipped;
                continue;
            }
            if ($char === '{') {
                $depth++;
                continue;
            }
            if ($char === '}') {
                $depth--;
                if ($depth === 0) {
                    return [$open, $i];
                }
            }
        }

        return null;
    }

    /** @return list<string> */
    private function phpFiles(string $dir): array
    {
        $files = [];
        $iterator = new \RecursiveIteratorIterator(
            new \RecursiveDirectoryIterator($dir, \FilesystemIterator::SKIP_DOTS),
        );
        foreach ($iterator as $entry) {
            if ($entry instanceof \SplFileInfo && $entry->getExtension() === 'php') {
                $files[] = $entry->getPathname();
            }
        }
        sort($files);

        return $files;
    }

    private function relativePath(string $file): string
    {
        $root = realpath(__DIR__ . '/../../../');
        $real = realpath($file);

        return $real !== false && $root !== false
            ? str_replace(chr(92), '/', substr($real, strlen($root) + 1))
            : $file;
    }
}
