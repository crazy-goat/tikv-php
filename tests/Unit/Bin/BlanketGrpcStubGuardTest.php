<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Bin;

use PHPUnit\Framework\TestCase;

/**
 * No blanket gRPC stub may answer every RPC with one response (issue #794).
 *
 * `->method('call')->willReturn($response)` (and the `callAsync` twin)
 * hands the same response to whichever RPC the code under test happens to
 * send, so a test that claims a specific RPC still passes when a different
 * one is sent — the class of defect #352/#779 converted in
 * `TransactionTest` and #794 swept from the rest of the suite. Converted
 * stubs name their method: `willReturnCallback` + `match` with a
 * `default => throw` arm. A stub pinned by `->with(...)` naming the method
 * is exempt, as is `willReturnOnConsecutiveCalls` (tracked separately).
 *
 * The one deliberate `willThrowException` survivor is the
 * `alwaysServerBusy()` helper in `RetryDeadlineTest`, which throws for
 * RawGet and RawPut alike and carries its justification comment in place;
 * this guard covers the `willReturn` forms only.
 */
final class BlanketGrpcStubGuardTest extends TestCase
{
    private const TESTS_DIR = __DIR__ . '/../../';

    public function testNoBlanketGrpcStubRemainsInTheSuite(): void
    {
        $violations = [];

        foreach ($this->phpFiles(self::TESTS_DIR) as $file) {
            $previousLine = '';
            $relative = $this->relativePath($file);
            if ($relative === 'tests/Unit/Bin/BlanketGrpcStubGuardTest.php') {
                continue;
            }
            foreach (explode("
", (string) file_get_contents($file)) as $index => $line) {
                if ($this->isBlanketStub($line) || $this->isBlanketMultilineStub($previousLine, $line)) {
                    $violations[] = $relative . ':' . ($index + 1) . ' ' . trim($line);
                }
                $previousLine = $line;
            }
        }

        self::assertSame([], $violations, 'Blanket gRPC stubs remain (issue #794): ' . implode('; ', $violations));
    }

    public function testGuardPatternCatchesTheOldShapeAndOnlyThatShape(): void
    {
        self::assertTrue($this->isBlanketStub('$grpc->method(' . "'call'" . ')->willReturn($response);'));
        self::assertTrue($this->isBlanketStub('$grpc->method(' . "'callAsync'" . ')->willReturn(GrpcFuture::completed($r));'));
        self::assertFalse($this->isBlanketStub('$grpc->method(' . "'call'" . ')->willReturnCallback(fn() => $r);'));
        self::assertFalse($this->isBlanketStub('$grpc->method(' . "'call'" . ')->willReturnOnConsecutiveCalls($a, $b);'));
        self::assertFalse($this->isBlanketStub('$grpc->method(' . 'call' . ')' . '->with(' . 'addr'));
        self::assertTrue($this->isBlanketMultilineStub("\$grpc->expects(\$this->once())->method('call')", '            ->willReturn(\$r);'));
        self::assertFalse($this->isBlanketMultilineStub("\$grpc->method('call')", '            ->willReturnCallback(fn() => \$r);'));
    }

    private function isBlanketStub(string $line): bool
    {
        $pattern = "/method\('(call|callAsync)'\).*->willReturn\((?!Callback|OnConsecutiveCalls)/";

        return preg_match($pattern, $line) === 1
            && !str_contains($line, '->with(');
    }

    private function isBlanketMultilineStub(string $previousLine, string $line): bool
    {
        $opensWillReturn = preg_match("/^\\s*->willReturn\\((?!Callback|OnConsecutiveCalls)/", $line) === 1;
        $opensMethod = preg_match("/->method\\('(call|callAsync)'\\)$/", trim($previousLine)) === 1;

        return $opensWillReturn && $opensMethod;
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
            ? str_replace("\\", '/', substr($real, strlen($root) + 1))
            : $file;
    }
}
