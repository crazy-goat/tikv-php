<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Docs;

use CrazyGoat\TiKV\Client\RawKv\RawKvClient;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use ReflectionMethod;

/**
 * Issue #812: the RawKvClient Operations table in docs/error-handling.md
 * claims "one row per public method" but omitted reapIdleChannels().
 *
 * The guard derives the method list by reflection (a restated list would
 * go stale silently, like the table did) and requires every public
 * RawKvClient method to be named in the first column of some row of the
 * section. Extra rows (ScanIterator) are allowed; a missing row is not.
 */
final class RawKvOperationsTableGuardTest extends TestCase
{
    public function testEveryPublicRawKvClientMethodHasAnOperationsRow(): void
    {
        $doc = (string) file_get_contents(__DIR__ . '/../../../docs/error-handling.md');
        $start = strpos($doc, "\n## RawKvClient Operations\n");
        self::assertNotFalse($start, 'RawKvClient Operations section exists');
        $end = strpos($doc, "\n## ", $start + 1);
        self::assertNotFalse($end, 'a section follows RawKvClient Operations');
        $section = substr($doc, $start, $end - $start);

        $named = [];
        foreach (explode("\n", $section) as $line) {
            if (!str_starts_with($line, '| ')) {
                continue;
            }
            $cells = explode('|', $line);
            $firstCell = $cells[1] ?? '';
            if (
                preg_match_all('/`([^`]*)`/', $firstCell, $m) === 0
                && preg_match_all('/([A-Za-z_][A-Za-z0-9_]*)\s*\(/', $firstCell, $m) === 0
            ) {
                continue;
            }
            foreach ($m[1] as $raw) {
                // `batchGet(array)` -> `batchGet`; `Class::next()` -> `next`.
                $beforeParen = explode('(', $raw)[0];
                $parts = explode('::', trim($beforeParen));
                $named[end($parts)] = true;
            }
        }

        $missing = [];
        $reflection = new ReflectionClass(RawKvClient::class);
        foreach ($reflection->getMethods(ReflectionMethod::IS_PUBLIC) as $method) {
            if ($method->getDeclaringClass()->getName() !== RawKvClient::class) {
                continue;
            }
            if (!isset($named[$method->getName()])) {
                $missing[] = $method->getName();
            }
        }

        self::assertSame(
            [],
            $missing,
            'public RawKvClient methods without a row in the RawKvClient Operations table',
        );
    }
}
