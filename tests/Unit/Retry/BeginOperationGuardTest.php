<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Retry;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Issue #857: the operation-wide retry budget (issue #223) is a convention
 * enforced by every fan-out entry point calling
 * {@see \CrazyGoat\TiKV\Client\Retry\RetryExecutor::beginOperation()} before
 * dispatching. Nothing behavioural stops a future fan-out method from
 * forgetting the call and silently returning to per-region budgets.
 *
 * This source guard pins the contract in both directions:
 *
 *  - every registered entry point must call `beginOperation()` before its
 *    first `execute()`/parallel fan-out in the same method body;
 *  - any other method in the five fan-out files that dispatches through
 *    `execute()`/`executeParallel*` without `beginOperation()` must be a
 *    reviewed helper that receives an already-begun executor (allowlist
 *    below) — a new entry point that forgets the call fails here with the
 *    file and method named.
 */
final class BeginOperationGuardTest extends TestCase
{
    private const CLIENT_SOURCE_DIR = __DIR__ . '/../../../src/Client';

    /** Fan-out files whose entry points own an operation budget. */
    private const FANOUT_FILES = [
        'RawKv/RawKvScanner.php',
        'RawKv/RawKvBatch.php',
        'RawKv/RawKvRangeOps.php',
        'TxnKv/TxnReader.php',
        'TxnKv/TwoPhaseCommitter.php',
    ];

    /**
     * Entry points that must start the shared budget themselves
     * (file relative to src/Client => method names).
     *
     * @var array<string, list<string>>
     */
    private const ENTRY_POINTS = [
        'RawKv/RawKvScanner.php' => ['scan', 'reverseScan', 'batchScanPerRange'],
        'RawKv/RawKvBatch.php' => ['batchGet', 'batchPut', 'batchDelete'],
        'RawKv/RawKvRangeOps.php' => ['deleteRange', 'checksum'],
        'TxnKv/TxnReader.php' => ['get', 'batchGet', 'scan'],
        'TxnKv/TwoPhaseCommitter.php' => ['commit', 'rollback', 'heartbeat'],
    ];

    /**
     * Reviewed helpers that dispatch through an executor the caller already
     * bounded with beginOperation() — directly as a parameter, or, for
     * RawKvBatch::executeFallbackCapped(), through the begun executor the
     * entry method captured in its dispatch closures. Adding a method here
     * is the explicit decision that it must never start (or reset) a budget
     * itself.
     *
     * One named exception: RawKvScanner::batchScanByRegion() dispatches
     * through a send no RetryExecutor owns (its comment says so); its
     * caller batchScan() falls back to batchScanPerRange(), which begins
     * the budget. Deliberate disjoint-path exception, not a begun helper.
     *
     * @var array<string, list<string>>
     */
    private const HELPERS = [
        'RawKv/RawKvScanner.php' => [
            'executeScanForRegion',
            'executeReverseScanForSubRange',
            'sendSubRangeScanAsync',
            'scanSegmentsInParallel',
            'batchScanByRegion',
            'scanUnbounded',
            'reverseScanUnbounded',
            'scanRangeAsync',
            'scanRangeSequentially',
            'scanPage',
        ],
        'RawKv/RawKvBatch.php' => [
            'executeFallbackCapped',
            'batchGetWithRetry',
            'batchPutWithRetry',
            'batchDeleteWithRetry',
        ],
        'RawKv/RawKvRangeOps.php' => ['deleteRangeWithRetry', 'checksumWithRetry'],
        'TxnKv/TxnReader.php' => [
            'executeScanForRegion',
            'executeReverseScanForRegion',
            'batchGetFromTiKV',
            'batchGetForRegionWithRetry',
        ],
        'TxnKv/TwoPhaseCommitter.php' => [
            'commitKeys',
            'batchRollback',
            'pessimisticRollbackAll',
            'prewriteWithRetry',
            'commitWithRetry',
            'batchRollbackWithRetry',
            'pessimisticRollbackWithRetry',
        ],
    ];

    /** Dispatch shapes that spend retry budget. */
    private const DISPATCH_TOKENS = ['->execute(', 'executeParallel(', 'executeParallelCapped(', 'fromRetryableDispatch('];

    public function testEveryRegisteredEntryPointBeginsTheOperationBudget(): void
    {
        $violations = [];
        foreach (self::ENTRY_POINTS as $file => $methods) {
            $parsed = $this->methodsOf($file);
            foreach ($methods as $method) {
                if (!isset($parsed[$method])) {
                    $violations[] = "$file::$method: registered entry point not found (renamed?)";
                    continue;
                }
                $body = $parsed[$method];
                $beginPos = strpos($body, 'beginOperation()');
                if ($beginPos === false) {
                    $violations[] = "$file::$method: entry point without beginOperation()";
                    continue;
                }
                $firstDispatch = $this->firstDispatchPos($body);
                if ($firstDispatch !== null && $firstDispatch < $beginPos) {
                    $violations[] = "$file::$method: dispatches before beginOperation()";
                }
            }
        }

        self::assertSame([], $violations, "Fan-out entry points must begin the shared retry budget (issue #857):\n" . implode("\n", $violations));
    }

    public function testNoUnregisteredMethodDispatchesWithoutBeginningTheBudget(): void
    {
        $violations = [];
        foreach (self::FANOUT_FILES as $file) {
            foreach ($this->methodsOf($file) as $method => $body) {
                $firstDispatch = $this->firstDispatchPos($body);
                if ($firstDispatch === null) {
                    continue;
                }
                if (in_array($method, self::HELPERS[$file], true)) {
                    continue;
                }
                $beginPos = strpos($body, 'beginOperation()');
                if ($beginPos === false) {
                    $violations[] = "$file::$method dispatches through execute()/executeParallel* without beginOperation() and is not on the reviewed helper allowlist";
                } elseif ($beginPos > $firstDispatch) {
                    $violations[] = "$file::$method dispatches before its beginOperation() call";
                }
            }
        }

        self::assertSame([], $violations, "Unregistered fan-out dispatch (issue #857):\n" . implode("\n", $violations));
    }

    /**
     * @return array<string, array{string, bool}>
     */
    public static function dispatchBodyProvider(): array
    {
        return [
            'begun executor dispatch is fine' => ['$e = $e->beginOperation(); $e->execute($k, $op);', true],
            'fan-out dispatch after begin is fine' => ['$e = $e->beginOperation(); executeParallelCapped($calls, 2, 1000);', true],
            'retryable dispatch after begin is fine' => ['$e = $e->beginOperation(); CheckedGrpcFuture::fromRetryableDispatch($op, $e);', true],
            'bare execute is a violation' => ['$e->execute($k, $op);', false],
            'bare parallel fan-out is a violation' => ['executeParallel($calls, 1000);', false],
            'bare retryable dispatch is a violation' => ['CheckedGrpcFuture::fromRetryableDispatch($op, $e);', false],
            'dispatch before begin is a violation' => ['$e->execute($k, $op); $e = $e->beginOperation();', false],
            'no dispatch is fine' => ['return $key;', true],
        ];
    }

    #[DataProvider('dispatchBodyProvider')]
    public function testDispatchDetection(string $body, bool $expectedClean): void
    {
        $dispatchPos = $this->firstDispatchPos($body);
        $beginPos = strpos($body, 'beginOperation()');
        $clean = $dispatchPos === null
            || ($beginPos !== false && $beginPos < $dispatchPos);
        self::assertSame($expectedClean, $clean);
    }

    private function firstDispatchPos(string $body): ?int
    {
        $first = null;
        foreach (self::DISPATCH_TOKENS as $token) {
            $pos = strpos($body, $token);
            if ($pos !== false && ($first === null || $pos < $first)) {
                $first = $pos;
            }
        }

        return $first;
    }

    /**
     * Method name => body (comments and string literals blanked, braces
     * counted on the stripped text).
     *
     * @return array<string, string>
     */
    private function methodsOf(string $relativeFile): array
    {
        $path = self::CLIENT_SOURCE_DIR . '/' . $relativeFile;
        self::assertFileExists($path);
        $source = (string) file_get_contents($path);
        $stripped = $this->blankCommentsAndStrings($source);

        $methods = [];
        if (!preg_match_all('/function\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(/', $stripped, $matches, PREG_OFFSET_CAPTURE)) {
            return $methods;
        }

        foreach ($matches[1] as [$name, $nameOffset]) {
            $openBrace = strpos($stripped, '{', $nameOffset);
            if ($openBrace === false) {
                continue;
            }
            $depth = 0;
            $length = strlen($stripped);
            for ($i = $openBrace; $i < $length; $i++) {
                if ($stripped[$i] === '{') {
                    $depth++;
                } elseif ($stripped[$i] === '}') {
                    $depth--;
                    if ($depth === 0) {
                        $methods[$name] = substr($stripped, $openBrace, $i - $openBrace + 1);
                        break;
                    }
                }
            }
        }

        return $methods;
    }

    /**
     * Replace comment and string contents with spaces (newlines kept), so
     * brace matching and token search cannot be fooled by prose.
     */
    private function blankCommentsAndStrings(string $source): string
    {
        $out = '';
        $length = strlen($source);
        $i = 0;
        while ($i < $length) {
            $ch = $source[$i];
            $two = $i + 1 < $length ? $ch . $source[$i + 1] : '';
            if ($two === '//' || $ch === '#') {
                while ($i < $length && $source[$i] !== "\n") {
                    $out .= ' ';
                    $i++;
                }
                continue;
            }
            if ($two === '/*') {
                $out .= '  ';
                $i += 2;
                while ($i < $length && !($source[$i] === '*' && $i + 1 < $length && $source[$i + 1] === '/')) {
                    $out .= $source[$i] === "\n" ? "\n" : ' ';
                    $i++;
                }
                $out .= '  ';
                $i += 2;
                continue;
            }
            if ($ch === "'" || $ch === '"') {
                $quote = $ch;
                $out .= $ch;
                $i++;
                while ($i < $length) {
                    if ($source[$i] === '\\') {
                        $out .= '  ';
                        $i += 2;
                        continue;
                    }
                    if ($source[$i] === $quote) {
                        $out .= $quote;
                        $i++;
                        break;
                    }
                    $out .= $source[$i] === "\n" ? "\n" : ' ';
                    $i++;
                }
                continue;
            }
            $out .= $ch;
            $i++;
        }

        return $out;
    }
}
