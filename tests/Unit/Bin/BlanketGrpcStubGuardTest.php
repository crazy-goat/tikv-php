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
 * terminating `;`), so chained forms with intervening `->with(...)` lines
 * are seen. A stub is exempt when `->with(...)` pins the method argument
 * with a string literal in third position, when it uses
 * `willReturnCallback` (bodies are not inspected — a callback that
 * ignores its `$method` argument escapes by design), or when it uses
 * `willReturnOnConsecutiveCalls` (tracked separately by the issue).
 *
 * The one deliberate survivor is the `alwaysServerBusy()` helper in
 * `RetryDeadlineTest`, which throws for RawGet and RawPut alike and
 * carries its justification in its docblock; it is allow-listed by path
 * and snippet below.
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

        $survivor = '$grpc->method(' . $q . 'call' . $q . ')->willThrowException(new TiKvException(' . $q . 'ServerIsBusy' . $q . '));';
        self::assertSame([], $this->findViolations($survivor, 'tests/Unit/RawKv/RetryDeadlineTest.php'));
        self::assertNotSame([], $this->findViolations($survivor, 'tests/Unit/X.php'));
    }

    /** @return list<int> 1-based line numbers of blanket stub statements */
    private function findViolations(string $content, string $relativePath): array
    {
        $lines = [];

        if (preg_match_all("/->method\(\s*['\"]call(?:Async)?['\"]\s*\)/", $content, $matches, PREG_OFFSET_CAPTURE) !== 1 && $matches[0] === []) {
            return $lines;
        }

        foreach ($matches[0] as [, $offset]) {
            $end = strpos($content, ';', $offset);
            if ($end === false) {
                continue;
            }
            $statement = substr($content, $offset, $end - $offset);
            if ($this->isBlanketStatement($statement, $relativePath)) {
                $lines[] = substr_count(substr($content, 0, $offset), "
") + 1;
            }
        }

        return $lines;
    }

    private function isBlanketStatement(string $statement, string $relativePath): bool
    {
        $hasWillReturn = preg_match('/->willReturn\s*\(/', $statement) === 1;
        $hasThrow = str_contains($statement, '->willThrowException(');

        if (!$hasWillReturn && !$hasThrow) {
            return false;
        }

        if (str_contains($statement, '->with(') && $this->withPinsMethodLiteral($statement)) {
            return false;
        }

        return !$this->isAllowlistedSurvivor($relativePath, $statement);
    }

    private function withPinsMethodLiteral(string $statement): bool
    {
        return preg_match("/->with\(\s*[^,;]+,\s*[^,;]+,\s*['\"][A-Za-z]+['\"]/", $statement) === 1;
    }

    private function isAllowlistedSurvivor(string $relativePath, string $statement): bool
    {
        return $relativePath === 'tests/Unit/RawKv/RetryDeadlineTest.php'
            && str_contains($statement, 'ServerIsBusy');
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
