<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Bin;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Regression guard for issue #714, hardened in issue #1096: the style
 * checker must not silently exclude the `Cache\` namespace (or any other
 * path) from its scope.
 *
 * Under PHPCS the ruleset excluded `*.cache`, meant for `.phpunit.cache`,
 * but PHPCS turns exclude patterns into case-insensitive unanchored
 * regexes, so the pattern matched every path containing "cache" — the
 * whole `src/Client/Cache/` namespace and its tests were never linted.
 * PHPCS is gone (#624); the PHP-CS-Fixer Finder now defines the scope.
 * This guard pins the equivalent property for the Finder: `src/Client`
 * and `tests` are inside the `in()` array, no Finder filter call can
 * quietly narrow the scope, `name('*.php')` is the only name filter, and
 * any PHPCS ruleset file that comes back is checked case-insensitively.
 */
final class LintFinderScopeGuardTest extends TestCase
{
    private const FIXER_CONFIG_PATH = __DIR__ . '/../../../.php-cs-fixer.dist.php';

    /** @var list<string> */
    private const REQUIRED_IN_PATHS = ['/src/Client', '/tests'];

    /** @var list<string> */
    private const FORBIDDEN_FILTER_CALLS = ['exclude', 'notPath', 'notName', 'path', 'filter', 'depth'];

    public function testFixerFinderCoversClientAndTests(): void
    {
        $config = self::fixerConfig();

        self::assertSame(
            [],
            self::finderScopeViolations($config),
            'The PHP-CS-Fixer Finder must keep src/Client and tests in scope and add no narrowing filter (issues #714, #1096).',
        );
    }

    public function testGuardRejectsDeadPathStringOutsideInCall(): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            "        __DIR__ . '/src/Client',\n",
            '',
            $config,
        );
        $mutated = str_replace(
            'return (new PhpCsFixer\\Config())',
            "\$unused = __DIR__ . '/src/Client';\n\nreturn (new PhpCsFixer\\Config())",
            $mutated,
        );

        self::assertStringContainsString("'/src/Client'", $mutated, 'Fixture must keep the dead string.');
        self::assertContains(
            "The Finder in() array must contain '/src/Client'.",
            self::finderScopeViolations($mutated),
        );
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function forbiddenFilterProvider(): iterable
    {
        foreach (self::FORBIDDEN_FILTER_CALLS as $call) {
            yield $call => ['->' . $call . "('*')"];
            yield $call . ' with spaces' => ['->  ' . $call . "  ('*')"];
        }
    }

    #[DataProvider('forbiddenFilterProvider')]
    public function testGuardRejectsEveryFinderFilterCall(string $call): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            "->name('*.php')",
            "->name('*.php')\n    " . $call,
            $config,
        );

        self::assertNotSame($config, $mutated, 'Fixture must add the filter call to the Finder chain.');
        self::assertNotEmpty(
            self::finderScopeViolations($mutated),
            sprintf('The guard must reject the Finder filter call %s:', $call),
        );
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function changedNamePatternProvider(): iterable
    {
        yield 'different extension' => ["->name('*.phpc')"];
        yield 'second name filter' => ["->name('*.php')->name('*.phpc')"];
        yield 'name call with variable' => ['->name($pattern)'];
    }

    #[DataProvider('changedNamePatternProvider')]
    public function testGuardPinsNamePattern(string $replacement): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace("->name('*.php')", $replacement, $config);

        self::assertNotSame($config, $mutated, 'Fixture must change the name filter.');
        self::assertContains(
            "The Finder must call ->name('*.php') exactly once.",
            self::finderScopeViolations($mutated),
        );
    }

    public function testPhpcsRulesetDoesNotExcludeCachePaths(): void
    {
        foreach (['phpcs.xml.dist', 'phpcs.xml'] as $name) {
            $rulesetPath = __DIR__ . '/../../../' . $name;

            if (!file_exists($rulesetPath)) {
                self::assertFileDoesNotExist($rulesetPath);
                continue;
            }

            self::assertSame(
                [],
                self::phpcsRulesetViolations((string) file_get_contents($rulesetPath)),
                sprintf(
                    'A PHPCS exclude pattern of `*.cache` in %s matches every path containing "cache" and silently excludes the Cache\\ namespace (issue #714).',
                    $name,
                ),
            );
        }
    }

    public function testGuardRejectsUpperCaseCachePattern(): void
    {
        $violations = self::phpcsRulesetViolations('<rule ref="x"><exclude-pattern>*.CACHE</exclude-pattern></rule>');

        self::assertNotEmpty($violations, 'The PHPCS ruleset guard must match the cache pattern case-insensitively.');
    }

    public function testGuardAcceptsRulesetWithoutCachePattern(): void
    {
        self::assertSame([], self::phpcsRulesetViolations('<rule ref="x"><exclude-pattern>*.phpunit.cache</exclude-pattern></rule>'));
    }

    private static function fixerConfig(): string
    {
        return (string) file_get_contents(self::FIXER_CONFIG_PATH);
    }

    /**
     * @return list<string>
     */
    private static function finderScopeViolations(string $config): array
    {
        $violations = [];

        $inBlocks = [];
        preg_match_all('/->\s*in\s*\(\s*\[(.*?)]\s*\)/s', $config, $inBlocks);
        $inContents = implode("\n", $inBlocks[1]);

        foreach (self::REQUIRED_IN_PATHS as $path) {
            if (!str_contains($inContents, "'" . $path . "'")) {
                $violations[] = sprintf("The Finder in() array must contain '%s'.", $path);
            }
        }

        foreach (self::FORBIDDEN_FILTER_CALLS as $call) {
            if (preg_match('/->\s*' . preg_quote($call, '/') . '\s*\(/', $config) === 1) {
                $violations[] = sprintf(
                    'The PHP-CS-Fixer config must not call the Finder filter %s() (issues #714, #1096).',
                    $call,
                );
            }
        }

        $nameCalls = [];
        preg_match_all('/->\s*name\s*\(([^)]*)\)/', $config, $nameCalls);
        $normalised = array_map(
            static fn(string $argument): string => (string) preg_replace('/\s+/', '', $argument),
            $nameCalls[1],
        );
        if ($normalised !== ["'*.php'"]) {
            $violations[] = "The Finder must call ->name('*.php') exactly once.";
        }

        return $violations;
    }

    /**
     * @return list<string>
     */
    private static function phpcsRulesetViolations(string $ruleset): array
    {
        if (preg_match('/\*\.cache/i', $ruleset) === 1) {
            return ['The PHPCS ruleset must not exclude *.cache (case-insensitive).'];
        }

        return [];
    }
}
