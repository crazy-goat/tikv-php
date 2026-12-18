<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Bin;

use PHPUnit\Framework\TestCase;

/**
 * Regression guard for issue #1093: the lint tooling must keep the
 * benchmark scripts in scope.
 *
 * PHPStan, Rector and PHP-CS-Fixer each keep their own list of analysed
 * paths. A later edit can drop `benchmarks` from one list and leave the
 * lint run green, so this guard pins all three lists together.
 */
final class BenchmarkLintCoverageGuardTest extends TestCase
{
    private const ROOT = __DIR__ . '/../../..';

    public function testAllLintConfigsCoverBenchmarks(): void
    {
        $phpstan = $this->read('phpstan.neon');
        self::assertMatchesRegularExpression(
            '/^\s*-\s*benchmarks\s*$/m',
            $phpstan,
            'phpstan.neon must list benchmarks under parameters.paths (issue #1093).',
        );

        $rector = $this->read('rector.php');
        self::assertStringContainsString(
            "__DIR__ . '/benchmarks'",
            $rector,
            'rector.php must list benchmarks in withPaths() (issue #1093).',
        );

        $fixer = $this->read('.php-cs-fixer.dist.php');
        self::assertStringContainsString(
            "__DIR__ . '/benchmarks'",
            $fixer,
            'The PHP-CS-Fixer Finder must include benchmarks (issue #1093).',
        );
    }

    public function testDevelopmentDocsBenchmarkTemplateUsesABenchmarksNamespace(): void
    {
        $docs = $this->read('docs/development.md');

        self::assertStringContainsString(
            'namespace CrazyGoat\\TiKV\\Benchmarks\\BatchPerformance;',
            $docs,
            'The benchmark template in docs/development.md must show the per-file namespace used by all benchmarks (issue #1093).',
        );
    }

    private function read(string $path): string
    {
        $fullPath = self::ROOT . '/' . $path;
        $contents = file_get_contents($fullPath);

        self::assertNotFalse($contents, sprintf('Unable to read %s', $fullPath));

        return $contents;
    }
}
