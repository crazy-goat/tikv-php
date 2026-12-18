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
            if ($char === '/' && $i + 1 < $length) {
                $next = $content[$i + 1];
                if ($next === '/') {
                    $newline = strpos($content, "\n", $i);
                    if ($newline === false) {
                        return null;
                    }
                    $i = $newline;
                    continue;
                }
                if ($next === '*') {
                    $close = strpos($content, '*/', $i + 2);
                    if ($close === false) {
                        return null;
                    }
                    $i = $close + 1;
                    continue;
                }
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
        $open = strpos($statement, '->with(');
        if ($open === false) {
            return false;
        }
        $start = $open + strlen('->with(');
        $end = $this->matchingCloseParen($statement, $start);
        if ($end === null) {
            return false;
        }
        $args = $this->splitTopLevelArguments(substr($statement, $start, $end - $start));
        if (count($args) < 3) {
            return false;
        }

        return preg_match("/^(['\"])[A-Za-z]+\\1$/", trim($args[2])) === 1;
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
            if ($char === '/' && $i + 1 < $length) {
                $next = $content[$i + 1];
                if ($next === '/') {
                    $newline = strpos($content, "\n", $i);
                    if ($newline === false) {
                        return null;
                    }
                    $i = $newline;
                    continue;
                }
                if ($next === '*') {
                    $close = strpos($content, '*/', $i + 2);
                    if ($close === false) {
                        return null;
                    }
                    $i = $close + 1;
                    continue;
                }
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
