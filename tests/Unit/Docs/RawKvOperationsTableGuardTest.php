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

        // Keyed by Class::method: a bare name counts for RawKvClient, a
        // ScanIterator::next() row must not satisfy a (hypothetical)
        // RawKvClient::next(). Rows are only credited when their Throws
        // and Notes cells are non-empty (issue #812 review).
        $named = [];
        foreach (explode("\n", $section) as $line) {
            if (!str_starts_with($line, '| ')) {
                continue;
            }
            $cells = $this->splitRowCells($line);
            $firstCell = $cells[1] ?? '';
            $throwsCell = trim($cells[2] ?? '');
            $notesCell = trim($cells[3] ?? '');
            if ($throwsCell === '' || $notesCell === '') {
                continue;
            }
            if (
                preg_match_all('/`([^`]*)`/', $firstCell, $m) === 0
                && preg_match_all('/([A-Za-z_][A-Za-z0-9_]*)\s*\(/', $firstCell, $m) === 0
            ) {
                continue;
            }
            foreach ($m[1] as $raw) {
                // `batchGet(array)` -> RawKvClient::batchGet;
                // `ScanIterator::next()` -> ScanIterator::next.
                $beforeParen = explode('(', $raw)[0];
                $parts = explode('::', trim($beforeParen));
                $methodName = end($parts);
                $className = count($parts) > 1 ? $parts[0] : RawKvClient::class;
                $named[$className . '::' . $methodName] = true;
            }
        }

        $reflection = new ReflectionClass(RawKvClient::class);
        self::assertFalse(
            $reflection->getParentClass(),
            'RawKvClient has no parent class: the declaring-class filter below keeps full coverage',
        );

        $missing = [];
        foreach ($reflection->getMethods(ReflectionMethod::IS_PUBLIC) as $method) {
            if ($method->getDeclaringClass()->getName() !== RawKvClient::class) {
                continue;
            }
            if (!isset($named[RawKvClient::class . '::' . $method->getName()])) {
                $missing[] = $method->getName();
            }
        }

        self::assertSame(
            [],
            $missing,
            'public RawKvClient methods without a row in the RawKvClient Operations table',
        );
    }
    /**
     * Split a markdown table row on pipes outside backtick spans, so a
     * signature like `foo(int|string)` does not shift the Throws/Notes
     * cells (issue #812 review). Escaped pipes (\|) also stay in-cell.
     *
     * @return list<string>
     */
    private function splitRowCells(string $line): array
    {
        $cells = [];
        $current = '';
        $inBackticks = false;
        $length = strlen($line);
        for ($i = 0; $i < $length; $i++) {
            $ch = $line[$i];
            if ($ch === '\\' && $i + 1 < $length && $line[$i + 1] === '|') {
                $current .= $ch;
                continue;
            }
            if ($ch === '`') {
                $inBackticks = !$inBackticks;
                $current .= $ch;
                continue;
            }
            if ($ch === '|' && !$inBackticks) {
                $cells[] = $current;
                $current = '';
                continue;
            }
            $current .= $ch;
        }
        $cells[] = $current;

        return $cells;
    }
}
