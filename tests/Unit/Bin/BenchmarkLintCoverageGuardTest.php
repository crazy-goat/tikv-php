<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Bin;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Regression guard for issue #1093, hardened in issue #1144: the lint
 * tooling must keep the benchmark scripts in scope.
 *
 * PHPStan, Rector and PHP-CS-Fixer each keep their own list of analysed
 * paths. A later edit can drop `benchmarks` from one list and leave the
 * lint run green, so this guard pins all three lists together. The
 * Rector and PHP-CS-Fixer path lists are parsed as array items, so a
 * commented-out path no longer passes and spacing variants still pass.
 * Array items are read at token level, split on top-level commas only,
 * and path expressions are resolved to normalised absolute paths (issue
 * #1161, #1186): `dirname(...)`, concatenation and `.`/`..` segments count
 * when they resolve to the repository `benchmarks` directory, and a nested
 * array or call syntax inside a string or heredoc stays opaque.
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

        self::assertSame(
            [],
            self::rectorPathViolations($this->read('rector.php')),
            'rector.php must list benchmarks in withPaths() (issue #1093).',
        );

        self::assertSame(
            [],
            self::fixerInPathViolations($this->read('.php-cs-fixer.dist.php')),
            'The PHP-CS-Fixer Finder must include benchmarks (issue #1093).',
        );
    }

    public function testRectorGuardRejectsCommentedOutBenchmarksPath(): void
    {
        $rector = $this->read('rector.php');

        $lineComment = str_replace(
            "        __DIR__ . '/benchmarks',\n",
            "        // __DIR__ . '/benchmarks',\n",
            $rector,
        );
        self::assertNotSame($rector, $lineComment, 'Fixture must comment out the Rector benchmarks path.');
        self::assertNotSame([], self::rectorPathViolations($lineComment));

        $blockComment = str_replace(
            "        __DIR__ . '/benchmarks',\n",
            "        /* __DIR__ . '/benchmarks', */\n",
            $rector,
        );
        self::assertNotSame($rector, $blockComment, 'Fixture must comment out the Rector benchmarks path.');
        self::assertNotSame([], self::rectorPathViolations($blockComment));
    }

    public function testRectorGuardAcceptsSpacingVariants(): void
    {
        $rector = $this->read('rector.php');

        foreach (["__DIR__.'/benchmarks'", "__DIR__  .  '/benchmarks'"] as $variant) {
            $mutated = str_replace("__DIR__ . '/benchmarks'", $variant, $rector);

            self::assertNotSame($rector, $mutated, 'Fixture must change the Rector benchmarks spacing.');
            self::assertSame([], self::rectorPathViolations($mutated));
        }
    }

    public function testFixerGuardRejectsCommentedOutBenchmarksPath(): void
    {
        $fixer = $this->read('.php-cs-fixer.dist.php');

        $lineComment = str_replace(
            "        __DIR__ . '/benchmarks',\n",
            "        // __DIR__ . '/benchmarks',\n",
            $fixer,
        );
        self::assertNotSame($fixer, $lineComment, 'Fixture must comment out the Finder benchmarks path.');
        self::assertNotSame([], self::fixerInPathViolations($lineComment));

        $blockComment = str_replace(
            "        __DIR__ . '/benchmarks',\n",
            "        /* __DIR__ . '/benchmarks', */\n",
            $fixer,
        );
        self::assertNotSame($fixer, $blockComment, 'Fixture must comment out the Finder benchmarks path.');
        self::assertNotSame([], self::fixerInPathViolations($blockComment));
    }

    public function testFixerGuardAcceptsSpacingVariants(): void
    {
        $fixer = $this->read('.php-cs-fixer.dist.php');

        foreach (["__DIR__.'/benchmarks'", "__DIR__  .  '/benchmarks'"] as $variant) {
            $mutated = str_replace("__DIR__ . '/benchmarks'", $variant, $fixer);

            self::assertNotSame($fixer, $mutated, 'Fixture must change the Finder benchmarks spacing.');
            self::assertSame([], self::fixerInPathViolations($mutated));
        }
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function semanticallyEqualBenchmarksPathProvider(): iterable
    {
        yield 'dirname around the benchmarks path' => ["dirname(__DIR__ . '/unused') . '/benchmarks'"];
        yield 'parent segment' => ["__DIR__ . '/tests/../benchmarks'"];
        yield 'dirname levels' => ["dirname(__DIR__ . '/a/b', 2) . '/benchmarks'"];
    }

    #[DataProvider('semanticallyEqualBenchmarksPathProvider')]
    public function testGuardsAcceptSemanticallyEqualBenchmarksPathExpressions(string $expression): void
    {
        $rector = $this->read('rector.php');
        $mutatedRector = str_replace(
            "__DIR__ . '/benchmarks'",
            $expression,
            $rector,
        );
        self::assertNotSame($rector, $mutatedRector, 'Fixture must replace the Rector benchmarks path.');
        self::assertSame(
            [],
            self::rectorPathViolations($mutatedRector),
            sprintf('The Rector guard must accept the equivalent path expression %s (issue #1161).', $expression),
        );

        $fixer = $this->read('.php-cs-fixer.dist.php');
        $mutatedFixer = str_replace(
            "__DIR__ . '/benchmarks'",
            $expression,
            $fixer,
        );
        self::assertNotSame($fixer, $mutatedFixer, 'Fixture must replace the Finder benchmarks path.');
        self::assertSame(
            [],
            self::fixerInPathViolations($mutatedFixer),
            sprintf('The Finder guard must accept the equivalent path expression %s (issue #1161).', $expression),
        );
    }

    public function testGuardsRejectBenchmarksPathOutsideTheRepository(): void
    {
        $rector = $this->read('rector.php');
        $mutatedRector = str_replace(
            "__DIR__ . '/benchmarks'",
            "dirname(__DIR__) . '/benchmarks'",
            $rector,
        );
        self::assertNotSame($rector, $mutatedRector, 'Fixture must replace the Rector benchmarks path.');
        self::assertNotSame([], self::rectorPathViolations($mutatedRector));

        $fixer = $this->read('.php-cs-fixer.dist.php');
        $mutatedFixer = str_replace(
            "__DIR__ . '/benchmarks'",
            "dirname(__DIR__) . '/benchmarks'",
            $fixer,
        );
        self::assertNotSame($fixer, $mutatedFixer, 'Fixture must replace the Finder benchmarks path.');
        self::assertNotSame([], self::fixerInPathViolations($mutatedFixer));
    }

    public function testArrayItemsSplitsOnlyTopLevelCommas(): void
    {
        $config = "<?php\n\nreturn x()->withPaths([\n"
            . "    ['nested', 'items'],\n"
            . "    dirname(__DIR__, 2) . '/benchmarks',\n"
            . "    'a,b',\n"
            . "    foo(1, 2),\n"
            . "    __DIR__ . '/benchmarks',\n"
            . "]);\n";

        self::assertSame(
            [
                "['nested', 'items']",
                "dirname(__DIR__, 2) . '/benchmarks'",
                "'a,b'",
                'foo(1, 2)',
                "__DIR__ . '/benchmarks'",
            ],
            self::arrayItems($config, 'withPaths'),
            'arrayItems() must split on top-level commas only and keep nested arrays and calls whole (issue #1161).',
        );
    }

    public function testGuardsKeepItemsAfterNestedArraysStringsAndCallsWithCommas(): void
    {
        $insert = "['nested', 'x'], dirname(__DIR__, 2) . '/benchmarks', 'a,b', foo(1, 2), __DIR__ . '/benchmarks'";

        $rector = $this->read('rector.php');
        $mutatedRector = str_replace(
            "__DIR__ . '/benchmarks'",
            $insert,
            $rector,
        );
        self::assertNotSame($rector, $mutatedRector, 'Fixture must prepend comma-bearing items before the Rector benchmarks path.');
        self::assertSame([], self::rectorPathViolations($mutatedRector));

        $fixer = $this->read('.php-cs-fixer.dist.php');
        $mutatedFixer = str_replace(
            "__DIR__ . '/benchmarks'",
            $insert,
            $fixer,
        );
        self::assertNotSame($fixer, $mutatedFixer, 'Fixture must prepend comma-bearing items before the Finder benchmarks path.');
        self::assertSame([], self::fixerInPathViolations($mutatedFixer));
    }

    public function testGuardsRejectBenchmarksPathNestedInsideAnotherArray(): void
    {
        $rector = $this->read('rector.php');
        $mutatedRector = str_replace(
            "__DIR__ . '/benchmarks'",
            "['x'], [__DIR__ . '/benchmarks']",
            $rector,
        );
        self::assertNotSame($rector, $mutatedRector, 'Fixture must nest the Rector benchmarks path.');
        self::assertNotSame([], self::rectorPathViolations($mutatedRector));

        $fixer = $this->read('.php-cs-fixer.dist.php');
        $mutatedFixer = str_replace(
            "__DIR__ . '/benchmarks'",
            "['x'], [__DIR__ . '/benchmarks']",
            $fixer,
        );
        self::assertNotSame($fixer, $mutatedFixer, 'Fixture must nest the Finder benchmarks path.');
        self::assertNotSame([], self::fixerInPathViolations($mutatedFixer));
    }

    public function testGuardsIgnoreCallSyntaxInsideStringLiteralsAndHeredocs(): void
    {
        $rector = $this->read('rector.php');
        $mutatedRector = str_replace(
            'return RectorConfig::configure()',
            "\$decoy = \"->withPaths(['/decoy']);\";\n\nreturn RectorConfig::configure()",
            $rector,
        );
        self::assertNotSame($rector, $mutatedRector, 'Fixture must add a decoy string before the Rector call.');
        self::assertSame(
            [],
            self::rectorPathViolations($mutatedRector),
            'A string literal containing withPaths([ before the real call must not hide the Rector benchmarks path (issue #1186).',
        );

        $fixer = $this->read('.php-cs-fixer.dist.php');
        $mutatedFixer = str_replace(
            '$finder = ' . \PhpCsFixer\Finder::class . '::create()',
            "\$decoy = \"->in(['/decoy']);\";\n\n\$finder = PhpCsFixer\\Finder::create()",
            $fixer,
        );
        self::assertNotSame($fixer, $mutatedFixer, 'Fixture must add a decoy string before the Finder call.');
        self::assertSame(
            [],
            self::fixerInPathViolations($mutatedFixer),
            'A string literal containing ->in([ before the real call must not hide the Finder benchmarks path (issue #1186).',
        );

        $config = "<?php\n\n\$decoy = <<<'PHP'\n->withPaths(['/fake'])\n]\nPHP;\n\nreturn x()->in([\n    __DIR__ . '/a',\n    <<<'TXT'\n    a ] , b\n    TXT,\n    __DIR__ . '/b',\n]);\n";
        $items = self::arrayItems($config, 'in');
        self::assertIsArray($items);
        self::assertCount(3, $items);
        self::assertSame("__DIR__ . '/a'", $items[0]);
        self::assertSame("__DIR__ . '/b'", $items[2]);
    }

    public function testGuardsRejectBenchmarksPathOnlyInsideStringLiteral(): void
    {
        $rector = $this->read('rector.php');
        $mutatedRector = str_replace("        __DIR__ . '/benchmarks',\n", '', $rector);
        $mutatedRector = str_replace(
            'return RectorConfig::configure()',
            "\$decoy = \"->withPaths([__DIR__ . '/benchmarks']);\";\n\nreturn RectorConfig::configure()",
            $mutatedRector,
        );
        self::assertNotSame($rector, $mutatedRector, 'Fixture must move the Rector benchmarks path into a string.');
        self::assertNotSame(
            [],
            self::rectorPathViolations($mutatedRector),
            'A benchmarks path inside a string literal must not satisfy the Rector guard (issue #1186).',
        );

        $fixer = $this->read('.php-cs-fixer.dist.php');
        $mutatedFixer = str_replace("        __DIR__ . '/benchmarks',\n", '', $fixer);
        $mutatedFixer = str_replace(
            '$finder = ' . \PhpCsFixer\Finder::class . '::create()',
            "\$decoy = \"->in([__DIR__ . '/benchmarks']);\";\n\n\$finder = PhpCsFixer\\Finder::create()",
            $mutatedFixer,
        );
        self::assertNotSame($fixer, $mutatedFixer, 'Fixture must move the Finder benchmarks path into a string.');
        self::assertNotSame(
            [],
            self::fixerInPathViolations($mutatedFixer),
            'A benchmarks path inside a string literal must not satisfy the Finder guard (issue #1186).',
        );
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function stringLiteralWithCommentMarkerProvider(): iterable
    {
        yield 'double slash in string' => ["'https://example.com'"];
        yield 'hash in string' => ["'*.php#1'"];
    }

    #[DataProvider('stringLiteralWithCommentMarkerProvider')]
    public function testGuardsKeepStringLiteralsContainingCommentMarkers(string $literal): void
    {
        $rector = $this->read('rector.php');
        $mutatedRector = str_replace(
            "        __DIR__ . '/benchmarks',\n",
            "        {$literal}, __DIR__ . '/benchmarks',\n",
            $rector,
        );
        self::assertNotSame($rector, $mutatedRector, 'Fixture must add the string literal before the Rector benchmarks path.');
        self::assertSame(
            [],
            self::rectorPathViolations($mutatedRector),
            sprintf('A comment marker inside the string literal %s must not hide the Rector benchmarks path (issue #1160).', $literal),
        );

        $fixer = $this->read('.php-cs-fixer.dist.php');
        $mutatedFixer = str_replace(
            "        __DIR__ . '/benchmarks',\n",
            "        {$literal}, __DIR__ . '/benchmarks',\n",
            $fixer,
        );
        self::assertNotSame($fixer, $mutatedFixer, 'Fixture must add the string literal before the Finder benchmarks path.');
        self::assertSame(
            [],
            self::fixerInPathViolations($mutatedFixer),
            sprintf('A comment marker inside the string literal %s must not hide the Finder benchmarks path (issue #1160).', $literal),
        );
    }

    public function testCommentStrippingKeepsPhpAttributes(): void
    {
        $source = "<?php\n\n#[SomeAttribute]\nfinal class Example {}\n";

        self::assertSame(
            $source,
            self::stripComments($source),
            'A PHP 8 attribute must not be treated as a # comment (issue #1160).',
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

    /**
     * @return list<string>
     */
    private static function rectorPathViolations(string $config): array
    {
        $paths = self::arrayItems($config, 'withPaths');

        if ($paths === null) {
            return ['rector.php must call withPaths([...]).'];
        }

        return self::containsBenchmarksPath($paths)
            ? []
            : ["rector.php must list benchmarks in withPaths() (issue #1093)."];
    }

    /**
     * @return list<string>
     */
    private static function fixerInPathViolations(string $config): array
    {
        $paths = self::arrayItems($config, 'in');

        if ($paths === null) {
            return ['The PHP-CS-Fixer Finder must call ->in([...]).'];
        }

        return self::containsBenchmarksPath($paths)
            ? []
            : ['The PHP-CS-Fixer Finder must include benchmarks (issue #1093).'];
    }

    /**
     * @param list<string> $paths
     */
    private static function containsBenchmarksPath(array $paths): bool
    {
        $benchmarks = ConfigPathResolver::normalise(self::ROOT . '/benchmarks');
        foreach ($paths as $path) {
            if (ConfigPathResolver::resolve($path, self::ROOT) === $benchmarks) {
                return true;
            }
        }

        return false;
    }

    private static function stripComments(string $source): string
    {
        $code = '';
        foreach (token_get_all($source) as $token) {
            if (is_array($token)) {
                if ($token[0] === T_COMMENT || $token[0] === T_DOC_COMMENT) {
                    $code .= ' ';
                    continue;
                }
                $code .= $token[1];
                continue;
            }
            $code .= $token;
        }

        return $code;
    }

    /**
     * Extract the top-level items of every array passed to `-><name>([...])`
     * at token level, so comments, strings and heredocs stay opaque, nested
     * arrays and calls stay one item, and commas inside strings or nested
     * calls do not split an item (issues #1161, #1186).
     *
     * @return list<string>|null
     */
    private static function arrayItems(string $config, string $name): ?array
    {
        return LintConfigArrayScanner::itemsAfterCall($config, $name);
    }

    public function testEveryBenchmarkFileDeclaresABenchmarksNamespace(): void
    {
        self::assertNotEmpty(self::benchmarkFiles(), 'benchmarks/ must contain at least one PHP file.');

        $violations = self::benchmarkNamespaceViolations();
        self::assertSame([], $violations, implode("\n", $violations));
    }

    public function testNamespaceGuardScansNestedBenchmarkFiles(): void
    {
        $base = sys_get_temp_dir() . '/BenchmarkGuardWitness' . bin2hex(random_bytes(4));
        $directoryName = 'GuardWitness' . bin2hex(random_bytes(4));
        $directory = $base . '/' . $directoryName;
        $relative = $directoryName . '/NestedBenchmark.php';
        $file = $directory . '/NestedBenchmark.php';

        self::assertTrue(mkdir($directory, 0o777, true), 'The witness directory must be created.');
        try {
            $written = file_put_contents(
                $file,
                "<?php\n\ndeclare(strict_types=1);\n\nnamespace CrazyGoat\\TiKV\\Other;\n",
            );
            self::assertNotFalse($written, 'The witness benchmark file must be written.');

            self::assertContains($relative, self::benchmarkFiles($base));
            $matching = array_values(array_filter(
                self::benchmarkNamespaceViolations($base),
                static fn(string $violation): bool => str_starts_with($violation, $relative . ': '),
            ));
            self::assertCount(1, $matching, 'A nested benchmark file with a wrong namespace must fail the guard.');
        } finally {
            if (is_file($file)) {
                unlink($file);
            }
            if (is_dir($directory)) {
                rmdir($directory);
            }
            if (is_dir($base)) {
                rmdir($base);
            }
        }
    }

    public function testNamespaceGuardSkipsUpperCasePhpExtension(): void
    {
        $base = sys_get_temp_dir() . '/BenchmarkGuardWitness' . bin2hex(random_bytes(4));
        $directory = $base . '/Fixture';
        $file = $directory . '/UpperCase.PHP';

        self::assertTrue(mkdir($directory, 0o777, true), 'The witness directory must be created.');
        try {
            $written = file_put_contents(
                $file,
                "<?php\n\ndeclare(strict_types=1);\n\nnamespace CrazyGoat\\TiKV\\Other;\n",
            );
            self::assertNotFalse($written, 'The witness benchmark file must be written.');

            self::assertNotContains('Fixture/UpperCase.PHP', self::benchmarkFiles($base));
            self::assertSame([], self::benchmarkNamespaceViolations($base));
        } finally {
            if (is_file($file)) {
                unlink($file);
            }
            if (is_dir($directory)) {
                rmdir($directory);
            }
            if (is_dir($base)) {
                rmdir($base);
            }
        }
    }

    public function testGuardRejectsBenchmarkFileWithoutNamespace(): void
    {
        $contents = "<?php\n\ndeclare(strict_types=1);\n\nrequire __DIR__ . '/../vendor/autoload.php';\n";

        self::assertNotNull(self::benchmarkNamespaceViolation($contents), 'A benchmark file without a namespace must fail the guard.');
    }

    public function testGuardRejectsBenchmarkFileOutsideBenchmarksNamespace(): void
    {
        $contents = "<?php\n\ndeclare(strict_types=1);\n\nnamespace CrazyGoat\\TiKV\\Other;\n";

        self::assertNotNull(self::benchmarkNamespaceViolation($contents), 'A benchmark file outside CrazyGoat\\TiKV\\Benchmarks\\ must fail the guard.');
    }

    public function testGuardAcceptsBenchmarkFileWithBenchmarksNamespace(): void
    {
        $contents = "<?php\n\ndeclare(strict_types=1);\n\nnamespace CrazyGoat\\TiKV\\Benchmarks\\RegionCache;\n";

        self::assertNull(self::benchmarkNamespaceViolation($contents));
    }

    public function testGuardRejectsBenchmarkFileWithTwoUnbracketedNamespaces(): void
    {
        $contents = "<?php\n\ndeclare(strict_types=1);\n\n"
            . "namespace CrazyGoat\\TiKV\\Benchmarks\\One;\n"
            . "class A {}\n"
            . "namespace CrazyGoat\\TiKV\\Other;\n"
            . "class B {}\n";

        self::assertNotNull(self::benchmarkNamespaceViolation($contents), 'A second unbracketed namespace outside Benchmarks must fail the guard (issue #1180).');
    }

    public function testGuardRejectsBenchmarkFileWithOtherUnbracketedNamespaceFirst(): void
    {
        $contents = "<?php\n\ndeclare(strict_types=1);\n\n"
            . "namespace CrazyGoat\\TiKV\\Other;\n"
            . "class A {}\n"
            . "namespace CrazyGoat\\TiKV\\Benchmarks\\One;\n"
            . "class B {}\n";

        self::assertNotNull(self::benchmarkNamespaceViolation($contents), 'A second unbracketed namespace in Benchmarks must still fail the guard when another namespace exists (issue #1180).');
    }

    public function testGuardRejectsBenchmarkFileWithTwoBracketedNamespaces(): void
    {
        $contents = "<?php\n\ndeclare(strict_types=1);\n\n"
            . "namespace CrazyGoat\\TiKV\\Benchmarks\\One {\n"
            . "    class A {}\n"
            . "}\n"
            . "namespace CrazyGoat\\TiKV\\Other {\n"
            . "    class B {}\n"
            . "}\n";

        self::assertNotNull(self::benchmarkNamespaceViolation($contents), 'A bracketed namespace outside Benchmarks must fail the guard even with one inside Benchmarks (issue #1180).');
    }

    public function testGuardRejectsBenchmarkFileWithOtherBracketedNamespaceFirst(): void
    {
        $contents = "<?php\n\ndeclare(strict_types=1);\n\n"
            . "namespace CrazyGoat\\TiKV\\Other {\n"
            . "    class A {}\n"
            . "}\n"
            . "namespace CrazyGoat\\TiKV\\Benchmarks\\One {\n"
            . "    class B {}\n"
            . "}\n";

        self::assertNotNull(self::benchmarkNamespaceViolation($contents), 'A bracketed namespace in Benchmarks must fail the guard when another bracketed namespace exists (issue #1180).');
    }

    public function testGuardAcceptsBenchmarkFileWithSingleBracketedBenchmarksNamespace(): void
    {
        $contents = "<?php\n\ndeclare(strict_types=1);\n\n"
            . "namespace CrazyGoat\\TiKV\\Benchmarks\\One {\n"
            . "    class A {}\n"
            . "}\n";

        self::assertNull(self::benchmarkNamespaceViolation($contents), 'A single bracketed Benchmarks namespace must pass the guard.');
    }

    public function testGuardRejectsFakeNamespaceInBlockCommentWithRealNamespaceOutsideBenchmarks(): void
    {
        $contents = "<?php\n\n/*\nnamespace CrazyGoat\\TiKV\\Benchmarks\\Fake;\n*/\n\nnamespace CrazyGoat\\TiKV\\Other;\n";

        self::assertNotNull(self::benchmarkNamespaceViolation($contents), 'A fake namespace inside a block comment must not satisfy the guard.');
    }

    public function testGuardRejectsFakeNamespaceInStringWithNoRealNamespace(): void
    {
        $contents = "<?php\n\n\$text = 'namespace CrazyGoat\\TiKV\\Benchmarks\\Fake;';\n";

        self::assertNotNull(self::benchmarkNamespaceViolation($contents), 'A fake namespace inside a string must not satisfy the guard.');
    }

    public function testGuardRejectsFakeNamespaceInHeredocWithNoRealNamespace(): void
    {
        $contents = "<?php\n\n\$text = <<<'PHP'\nnamespace CrazyGoat\\TiKV\\Benchmarks\\Fake;\nPHP;\n";

        self::assertNotNull(self::benchmarkNamespaceViolation($contents), 'A fake namespace inside a heredoc must not satisfy the guard.');
    }

    /**
     * @return list<string>
     */
    private static function benchmarkFiles(string $benchmarks = self::ROOT . '/benchmarks'): array
    {
        $prefixLength = strlen($benchmarks) + 1;
        $files = [];

        $iterator = new \RecursiveIteratorIterator(
            new \RecursiveDirectoryIterator($benchmarks, \FilesystemIterator::SKIP_DOTS),
        );
        foreach ($iterator as $file) {
            if ($file instanceof \SplFileInfo && $file->isFile() && $file->getExtension() === 'php') {
                $files[] = substr($file->getPathname(), $prefixLength);
            }
        }
        sort($files);

        return $files;
    }

    /**
     * @return list<string>
     */
    private static function benchmarkNamespaceViolations(string $benchmarks = self::ROOT . '/benchmarks'): array
    {
        $violations = [];

        foreach (self::benchmarkFiles($benchmarks) as $relative) {
            $contents = file_get_contents($benchmarks . '/' . $relative);
            if ($contents === false) {
                $violations[] = sprintf('%s: unable to read file', $relative);
                continue;
            }

            $violation = self::benchmarkNamespaceViolation($contents);
            if ($violation !== null) {
                $violations[] = sprintf('%s: %s', $relative, $violation);
            }
        }

        return $violations;
    }

    private static function benchmarkNamespaceViolation(string $contents): ?string
    {
        $tokens = token_get_all($contents);
        $count = count($tokens);
        $declarations = 0;
        $violation = 'Benchmark files must declare exactly one CrazyGoat\\TiKV\\Benchmarks\\... namespace (issue #1145, #1180).';

        for ($i = 0; $i < $count; $i++) {
            $token = $tokens[$i];
            if (!is_array($token) || $token[0] !== T_NAMESPACE) {
                continue;
            }

            $declarations++;
            $name = '';
            $j = $i + 1;
            while ($j < $count) {
                $next = $tokens[$j];
                if (is_string($next)) {
                    break;
                }
                if (in_array($next[0], [T_WHITESPACE, T_COMMENT, T_DOC_COMMENT], true)) {
                    $j++;
                    continue;
                }
                if (in_array($next[0], [T_STRING, T_NS_SEPARATOR, T_NAME_QUALIFIED, T_NAME_FULLY_QUALIFIED], true)) {
                    $name .= $next[1];
                    $j++;
                    continue;
                }
                break;
            }

            $terminator = $tokens[$j] ?? null;
            if (
                ($terminator !== ';' && $terminator !== '{')
                || preg_match('/^CrazyGoat\\\\TiKV\\\\Benchmarks\\\\[A-Za-z_][A-Za-z0-9_]*(?:\\\\[A-Za-z_][A-Za-z0-9_]*)*$/', $name) !== 1
            ) {
                return $violation;
            }

            $i = $j;
        }

        if ($declarations !== 1) {
            return $violation;
        }

        return null;
    }

    private function read(string $path): string
    {
        $fullPath = self::ROOT . '/' . $path;
        $contents = file_get_contents($fullPath);

        self::assertNotFalse($contents, sprintf('Unable to read %s', $fullPath));

        return $contents;
    }
}
