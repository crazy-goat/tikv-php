<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Bin;

use PHPUnit\Framework\TestCase;

/**
 * Regression guard for issue #714: the style checker must not silently
 * exclude the `Cache\` namespace (or any other path) from its scope.
 *
 * Under PHPCS the ruleset excluded `*.cache`, meant for `.phpunit.cache`,
 * but PHPCS turns exclude patterns into case-insensitive unanchored
 * regexes, so the pattern matched every path containing "cache" — the
 * whole `src/Client/Cache/` namespace and its tests were never linted.
 * PHPCS is gone (#624); the PHP-CS-Fixer Finder now defines the scope.
 * This guard pins the equivalent property for the Finder: `src/Client`
 * and `tests` are in scope, and no Finder exclude call can quietly drop
 * a subtree again.
 */
final class LintFinderScopeGuardTest extends TestCase
{
    private const FIXER_CONFIG_PATH = __DIR__ . '/../../../.php-cs-fixer.dist.php';

    public function testFixerFinderCoversClientAndTests(): void
    {
        $config = (string) file_get_contents(self::FIXER_CONFIG_PATH);

        self::assertStringContainsString(
            "'/src/Client'",
            $config,
            'The PHP-CS-Fixer Finder must include src/Client, so the Cache\\ namespace stays in the style scope (issue #714).',
        );
        self::assertStringContainsString(
            "'/tests'",
            $config,
            'The PHP-CS-Fixer Finder must include tests, so Cache tests stay in the style scope (issue #714).',
        );
    }

    public function testFixerFinderHasNoExcludeCallThatCouldDropASubtree(): void
    {
        $config = (string) file_get_contents(self::FIXER_CONFIG_PATH);

        foreach (['->exclude(', 'notPath('] as $forbidden) {
            self::assertStringNotContainsString(
                $forbidden,
                $config,
                sprintf(
                    'The PHP-CS-Fixer config must not contain "%s": an exclude call can silently drop a whole subtree from the style scope, as the PHPCS `*.cache` pattern dropped the Cache\\ namespace (issue #714).',
                    $forbidden,
                ),
            );
        }
    }

    public function testPhpcsRulesetDoesNotExcludeCachePaths(): void
    {
        $rulesetPath = __DIR__ . '/../../../phpcs.xml.dist';

        if (!file_exists($rulesetPath)) {
            // PHPCS was removed in #624; the Finder guard above covers the successor config.
            self::assertFileDoesNotExist($rulesetPath);

            return;
        }

        self::assertStringNotContainsString(
            '*.cache',
            (string) file_get_contents($rulesetPath),
            'A PHPCS exclude pattern of `*.cache` matches every path containing "cache" and silently excludes the Cache\\ namespace (issue #714).',
        );
    }
}
