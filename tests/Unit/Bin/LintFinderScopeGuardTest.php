<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Bin;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Regression guard for issue #714, hardened in issues #1096 and #1159: the style
 * checker must not silently exclude the `Cache\` namespace (or any other
 * path) from its scope.
 *
 * Under PHPCS the ruleset excluded `*.cache`, meant for `.phpunit.cache`,
 * but PHPCS turns exclude patterns into case-insensitive unanchored
 * regexes, so the pattern matched every path containing "cache" — the
 * whole `src/Client/Cache/` namespace and its tests were never linted.
 * PHPCS is gone (#624); the PHP-CS-Fixer Finder now defines the scope.
 * This guard pins the equivalent property for the Finder: `src/Client`,
 * `tests` and `benchmarks` are inside the `in()` array, no Finder filter call can
 * quietly narrow the scope, `name('*.php')` is the only name filter, and
 * any PHPCS ruleset file that comes back is checked for every exclude
 * pattern that would match `src/Client/Cache/...` under PHPCS matching:
 * the pattern is unanchored and case-insensitive (flag `i`), backticks are
 * the delimiter, only `\,` becomes `,` and `*` becomes `.*`; backslashes
 * are not escaped and `.` is a regex wildcard.
 *
 * The required `in()` paths are compared as resolved normalised absolute
 * paths (issue #1161), so an equivalent expression such as
 * `dirname(__DIR__ . '/unused') . '/benchmarks'` counts, while a path that
 * resolves outside the repository does not.
 */
final class LintFinderScopeGuardTest extends TestCase
{
    private const FIXER_CONFIG_PATH = __DIR__ . '/../../../.php-cs-fixer.dist.php';

    /** @var list<string> */
    private const REQUIRED_IN_PATHS = ['/src/Client', '/tests', '/benchmarks'];

    /** @var list<string> */
    private const FORBIDDEN_FILTER_CALLS = ['exclude', 'notPath', 'notName', 'path', 'filter', 'depth'];

    public function testFixerFinderCoversClientAndTests(): void
    {
        $config = self::fixerConfig();

        self::assertSame(
            [],
            self::finderScopeViolations($config),
            'The PHP-CS-Fixer Finder must keep src/Client, tests and benchmarks in scope and add no narrowing filter (issues #714, #1096, #1144).',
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
            'return (new ' . \PhpCsFixer\Config::class . '())',
            "\$unused = __DIR__ . '/src/Client';\n\nreturn (new PhpCsFixer\\Config())",
            $mutated,
        );

        self::assertStringContainsString("'/src/Client'", $mutated, 'Fixture must keep the dead string.');
        self::assertContains(
            "The Finder in() array must contain '/src/Client'.",
            self::finderScopeViolations($mutated),
        );
    }

    public function testGuardRejectsDeadPathStringInsideInCall(): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            "        __DIR__ . '/src/Client',\n",
            "        '/src/Client' . '/unused',\n",
            $config,
        );

        self::assertNotSame($config, $mutated, 'Fixture must replace the required path with a dead string.');
        self::assertContains(
            "The Finder in() array must contain '/src/Client'.",
            self::finderScopeViolations($mutated),
        );
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function semanticallyEqualPathProvider(): iterable
    {
        yield 'dirname around the path' => ["dirname(__DIR__ . '/unused') . '/benchmarks'"];
        yield 'parent segment' => ["__DIR__ . '/tests/../benchmarks'"];
        yield 'dirname levels' => ["dirname(__DIR__ . '/a/b', 2) . '/benchmarks'"];
    }

    #[DataProvider('semanticallyEqualPathProvider')]
    public function testGuardAcceptsSemanticallyEqualPathExpressions(string $expression): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            "__DIR__ . '/benchmarks'",
            $expression,
            $config,
        );

        self::assertNotSame($config, $mutated, 'Fixture must replace the required path with an equivalent expression.');
        self::assertSame(
            [],
            self::finderScopeViolations($mutated),
            sprintf('The guard must accept the equivalent path expression %s (issue #1161).', $expression),
        );
    }

    public function testGuardRejectsBenchmarksPathOutsideTheRepository(): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            "__DIR__ . '/benchmarks'",
            "dirname(__DIR__) . '/benchmarks'",
            $config,
        );

        self::assertNotSame($config, $mutated, 'Fixture must replace the required path with an outside path.');
        self::assertContains(
            "The Finder in() array must contain '/benchmarks'.",
            self::finderScopeViolations($mutated),
        );
    }

    public function testGuardKeepsItemsAfterStringsAndCallsWithCommas(): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            "        __DIR__ . '/src/Client',\n",
            "        'a,b', dirname(__DIR__, 2) . '/unused', foo(1, 2), __DIR__ . '/src/Client',\n",
            $config,
        );

        self::assertNotSame($config, $mutated, 'Fixture must prepend comma-bearing items before the required path.');
        self::assertSame([], self::finderScopeViolations($mutated));
    }

    public function testGuardIgnoresCallSyntaxInsideStringLiteralBeforeRealCall(): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            '$finder = ' . \PhpCsFixer\Finder::class . '::create()',
            "\$decoy = \"->in(['/decoy']);\";\n\n\$finder = PhpCsFixer\\Finder::create()",
            $config,
        );

        self::assertNotSame($config, $mutated, 'Fixture must add a decoy string before the real in() call.');
        self::assertSame(
            [],
            self::finderScopeViolations($mutated),
            'A string literal containing ->in([ before the real call must not hide the Finder paths (issue #1186).',
        );
    }

    public function testGuardRejectsRequiredPathOnlyInsideStringLiteral(): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace("        __DIR__ . '/benchmarks',\n", '', $config);
        $mutated = str_replace(
            '$finder = ' . \PhpCsFixer\Finder::class . '::create()',
            "\$decoy = \"->in([__DIR__ . '/benchmarks']);\";\n\n\$finder = PhpCsFixer\\Finder::create()",
            $mutated,
        );

        self::assertNotSame($config, $mutated, 'Fixture must move the required path into a string literal.');
        self::assertContains(
            "The Finder in() array must contain '/benchmarks'.",
            self::finderScopeViolations($mutated),
            'A required path inside a string literal must not satisfy the Finder guard (issue #1186).',
        );
    }

    public function testGuardRejectsRequiredPathInNestedInArray(): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            "        __DIR__ . '/benchmarks',\n",
            "        [__DIR__ . '/benchmarks'],\n",
            $config,
        );

        self::assertNotSame($config, $mutated, 'Fixture must nest the required path in a nested array.');
        self::assertContains(
            "The Finder in() array must contain '/benchmarks'.",
            self::finderScopeViolations($mutated),
        );
    }

    public function testGuardIgnoresCommentedOutFilterAndNameCalls(): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            "->name('*.php');",
            "->name('*.php');\n// ->exclude('*')\n// ->name('*.phpc')",
            $config,
        );

        self::assertNotSame($config, $mutated, 'Fixture must add commented-out Finder calls.');
        self::assertSame([], self::finderScopeViolations($mutated));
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
    public function testGuardKeepsStringLiteralsContainingCommentMarkers(string $literal): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            "        __DIR__ . '/src/Client',\n",
            "        {$literal}, __DIR__ . '/src/Client',\n",
            $config,
        );

        self::assertNotSame($config, $mutated, 'Fixture must add the string literal before the required path.');
        self::assertSame(
            [],
            self::finderScopeViolations($mutated),
            sprintf('A comment marker inside the string literal %s must not hide the rest of the line (issue #1160).', $literal),
        );
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function stringLiteralWithFinderCallProvider(): iterable
    {
        yield 'single-quoted exclude' => ["'->exclude('"];
        yield 'double-quoted name filter' => ["\"->name('*.phpc')\""];
        yield 'single-quoted in array start' => ["'->in(['"];
        yield 'nowdoc exclude' => ["<<<'TXT'\n->exclude('*')\nTXT"];
        yield 'heredoc interpolated filter' => ["<<<TXT\n{\$finder->path('x')}\nTXT"];
    }

    #[DataProvider('stringLiteralWithFinderCallProvider')]
    public function testGuardIgnoresFinderCallsInsideStrings(string $expression): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            'return (new ' . \PhpCsFixer\Config::class . '())',
            "\$note = " . $expression . ";\n\nreturn (new PhpCsFixer\\Config())",
            $config,
        );

        self::assertNotSame($config, $mutated, 'Fixture must add the string literal before the return statement.');
        self::assertSame(
            [],
            self::finderScopeViolations($mutated),
            sprintf('Finder call text inside the string literal %s must not count as a call or an in() array (issue #1186).', $expression),
        );
    }

    public function testGuardStillRejectsRealCallNextToStringLiteral(): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            "->name('*.php')",
            "->name('*.php')->exclude('*')",
            $config,
        );
        $mutated = str_replace(
            'return (new ' . \PhpCsFixer\Config::class . '())',
            "\$note = '->exclude(';\n\nreturn (new PhpCsFixer\\Config())",
            $mutated,
        );

        self::assertNotSame($config, $mutated, 'Fixture must add a real forbidden call next to a string literal.');
        self::assertContains(
            'The PHP-CS-Fixer config must not call the Finder filter exclude() (issues #714, #1096).',
            self::finderScopeViolations($mutated),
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

    public function testGuardIgnoresCommentedOutFinderFilterCalls(): void
    {
        $config = self::fixerConfig();
        $mutated = str_replace(
            "    ->name('*.php');\n",
            "    ->name('*.php');\n// ->exclude('*')\n// ->name('*.phpc')\n",
            $config,
        );

        self::assertNotSame($config, $mutated, 'Fixture must add commented-out Finder calls.');
        self::assertSame(
            [],
            self::finderScopeViolations($mutated),
            'Commented-out Finder filter and name calls must not count as active calls (issue #1160).',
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
                    'A PHPCS exclude pattern in %s matches src/Client/Cache/... and silently excludes the Cache\\ namespace (issue #714).',
                    $name,
                ),
            );
        }
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function cacheMatchingExcludePatternProvider(): iterable
    {
        yield '.cache' => ['<rule ref="x"><exclude-pattern>.cache</exclude-pattern></rule>'];
        yield '*cache*' => ['<rule ref="x"><exclude-pattern>*cache*</exclude-pattern></rule>'];
        yield 'cache' => ['<rule ref="x"><exclude-pattern>cache</exclude-pattern></rule>'];
        yield '*.cache' => ['<rule ref="x"><exclude-pattern>*.cache</exclude-pattern></rule>'];
        yield '*.CACHE' => ['<rule ref="x"><exclude-pattern>*.CACHE</exclude-pattern></rule>'];
        yield 'single cache file' => ['<rule ref="x"><exclude-pattern>StoreEntry.php</exclude-pattern></rule>'];
        yield 'CDATA *.cache' => ['<rule ref="x"><exclude-pattern><![CDATA[*.cache]]></exclude-pattern></rule>'];
        yield 'entity-encoded *.cache' => ['<rule ref="x"><exclude-pattern>&#42;.cache</exclude-pattern></rule>'];
    }

    #[DataProvider('cacheMatchingExcludePatternProvider')]
    public function testGuardRejectsCacheMatchingExcludePattern(string $ruleset): void
    {
        self::assertNotEmpty(
            self::phpcsRulesetViolations($ruleset),
            'The PHPCS ruleset guard must reject every exclude pattern that matches src/Client/Cache/...: ' . $ruleset,
        );
    }

    public function testGuardRejectsRulesetWithAllowedAndForbiddenPatterns(): void
    {
        $ruleset = '<rule ref="x"><exclude-pattern>*.phpunit.cache</exclude-pattern><exclude-pattern>.cache</exclude-pattern></rule>';

        self::assertCount(1, self::phpcsRulesetViolations($ruleset));
    }

    public function testGuardAcceptsRulesetWithoutCacheMatchingPattern(): void
    {
        self::assertSame([], self::phpcsRulesetViolations('<rule ref="x"><exclude-pattern>*.phpunit.cache</exclude-pattern></rule>'));
    }

    public function testGuardRejectsInvalidRegexExcludePattern(): void
    {
        $violations = self::phpcsRulesetViolations('<rule ref="x"><exclude-pattern>[</exclude-pattern></rule>');

        self::assertCount(1, $violations, 'The PHPCS ruleset guard must report an invalid exclude pattern.');
        self::assertStringContainsString(
            'missing terminating ] for character class',
            $violations[0],
            'The invalid-regex violation must include the PCRE compile error text.',
        );
    }

    public function testGuardRejectsInvalidXmlRuleset(): void
    {
        self::assertSame(
            ['The PHPCS ruleset is not valid XML (issue #714).'],
            self::phpcsRulesetViolations('<rule><exclude-pattern>'),
            'The PHPCS ruleset guard must report malformed XML as an invalid ruleset.',
        );
    }

    public function testGuardRejectsEmptyRuleset(): void
    {
        self::assertSame(
            ['The PHPCS ruleset is not valid XML (issue #714).'],
            self::phpcsRulesetViolations(''),
            'The PHPCS ruleset guard must report an empty ruleset as invalid XML instead of throwing (issue #1206).',
        );
    }

    public function testGuardRejectsWhitespaceOnlyRuleset(): void
    {
        self::assertSame(
            ['The PHPCS ruleset is not valid XML (issue #714).'],
            self::phpcsRulesetViolations(" \n\t"),
            'The PHPCS ruleset guard must report a whitespace-only ruleset as invalid XML (issue #1206).',
        );
    }

    public function testGuardRejectsEscapedSlashCacheExcludePattern(): void
    {
        $ruleset = '<rule ref="x"><exclude-pattern>src\/Client\/Cache</exclude-pattern></rule>';

        self::assertNotEmpty(
            self::phpcsRulesetViolations($ruleset),
            'The PHPCS ruleset guard must reject an escaped-slash pattern that matches src/Client/Cache/... (issue #1156).',
        );
    }

    public function testGuardAcceptsLeadingHashExcludePattern(): void
    {
        $ruleset = '<rule ref="x"><exclude-pattern>#*.cache</exclude-pattern></rule>';

        self::assertSame(
            [],
            self::phpcsRulesetViolations($ruleset),
            'PHPCS treats a leading # as a literal character, not as a delimiter (issue #1156).',
        );
    }

    private static function fixerConfig(): string
    {
        return (string) file_get_contents(self::FIXER_CONFIG_PATH);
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
     * @return list<string>
     */
    private static function finderScopeViolations(string $config): array
    {
        $violations = [];
        $calls = self::finderCalls($config);

        $root = dirname(__DIR__, 3);
        $inPaths = [];
        foreach (LintConfigArrayScanner::itemsAfterCall($config, 'in') ?? [] as $item) {
            $resolved = ConfigPathResolver::resolve($item, $root);
            if ($resolved !== null) {
                $inPaths[] = $resolved;
            }
        }

        foreach (self::REQUIRED_IN_PATHS as $path) {
            if (!in_array(ConfigPathResolver::normalise($root . $path), $inPaths, true)) {
                $violations[] = sprintf("The Finder in() array must contain '%s'.", $path);
            }
        }

        foreach (self::FORBIDDEN_FILTER_CALLS as $call) {
            foreach ($calls as $found) {
                if ($found['name'] === $call) {
                    $violations[] = sprintf(
                        'The PHP-CS-Fixer config must not call the Finder filter %s() (issues #714, #1096).',
                        $call,
                    );
                    break;
                }
            }
        }

        $normalised = [];
        foreach ($calls as $call) {
            if ($call['name'] === 'name') {
                $normalised[] = (string) preg_replace('/\s+/', '', $call['argument']);
            }
        }
        if ($normalised !== ["'*.php'"]) {
            $violations[] = "The Finder must call ->name('*.php') exactly once.";
        }

        return $violations;
    }

    /**
     * Return the Finder method calls in the token stream. String, heredoc,
     * nowdoc and encapsed string tokens never produce a call (issue #1186).
     *
     * @return list<array{name: string, argument: string}>
     */
    private static function finderCalls(string $config): array
    {
        $tokens = self::codeTokens($config);
        $calls = [];
        $count = count($tokens);
        $inHeredoc = false;
        $quote = null;
        for ($i = 0; $i < $count; $i++) {
            $token = $tokens[$i];
            if ($token['id'] === T_START_HEREDOC) {
                $inHeredoc = true;
                continue;
            }
            if ($token['id'] === T_END_HEREDOC) {
                $inHeredoc = false;
                continue;
            }
            if ($inHeredoc) {
                continue;
            }
            if ($quote !== null) {
                if ($token['id'] === null && $token['text'] === $quote) {
                    $quote = null;
                }
                continue;
            }
            if ($token['id'] === null && ($token['text'] === '"' || $token['text'] === '`')) {
                $quote = $token['text'];
                continue;
            }
            if ($token['id'] !== T_OBJECT_OPERATOR) {
                continue;
            }
            $nameIndex = self::nextSignificantToken($tokens, $i + 1);
            if ($nameIndex === null || $tokens[$nameIndex]['id'] !== T_STRING) {
                continue;
            }
            $parenIndex = self::nextSignificantToken($tokens, $nameIndex + 1);
            if ($parenIndex === null || $tokens[$parenIndex]['id'] !== null || $tokens[$parenIndex]['text'] !== '(') {
                continue;
            }
            $argument = '';
            $depth = 0;
            $closing = null;
            for ($j = $parenIndex + 1; $j < $count; $j++) {
                $text = $tokens[$j]['text'];
                if ($text === '(') {
                    $depth++;
                } elseif ($text === ')') {
                    if ($depth === 0) {
                        $closing = $j;
                        break;
                    }
                    $depth--;
                }
                $argument .= $text;
            }
            if ($closing === null) {
                continue;
            }
            $calls[] = ['name' => $tokens[$nameIndex]['text'], 'argument' => $argument];
            $i = $closing;
        }

        return $calls;
    }

    /**
     * @return list<array{id: int|null, text: string}>
     */
    private static function codeTokens(string $source): array
    {
        $tokens = [];
        foreach (token_get_all($source) as $token) {
            if (is_array($token)) {
                $text = ($token[0] === T_COMMENT || $token[0] === T_DOC_COMMENT) ? ' ' : $token[1];
                $tokens[] = ['id' => $token[0], 'text' => $text];
                continue;
            }
            $tokens[] = ['id' => null, 'text' => $token];
        }

        return $tokens;
    }

    /**
     * @param list<array{id: int|null, text: string}> $tokens
     */
    private static function nextSignificantToken(array $tokens, int $index): ?int
    {
        $count = count($tokens);
        for ($i = $index; $i < $count; $i++) {
            $id = $tokens[$i]['id'];
            if (in_array($id, [T_WHITESPACE, T_COMMENT, T_DOC_COMMENT], true)) {
                continue;
            }

            return $i;
        }

        return null;
    }

    /**
     * @return list<string>
     */
    private static function phpcsRulesetViolations(string $ruleset): array
    {
        if (trim($ruleset) === '') {
            return ['The PHPCS ruleset is not valid XML (issue #714).'];
        }

        $previous = libxml_use_internal_errors(true);
        $document = new \DOMDocument();
        $loaded = $document->loadXML($ruleset);
        libxml_clear_errors();
        libxml_use_internal_errors($previous);

        if (!$loaded) {
            return ['The PHPCS ruleset is not valid XML (issue #714).'];
        }

        $nodes = $document->getElementsByTagName('exclude-pattern');
        if ($nodes->length < 1) {
            return [];
        }

        $cachePaths = self::cacheSourcePaths();
        if ($cachePaths === []) {
            return ['The guard found no .php files under src/Client/Cache/.'];
        }

        $violations = [];
        foreach ($nodes as $node) {
            $pattern = trim($node->textContent);
            $verdict = null;
            $error = null;
            foreach ($cachePaths as $path) {
                $verdict = self::phpcsPatternMatch($pattern, $path, $error);
                if ($verdict !== false) {
                    break;
                }
            }

            if ($verdict === null) {
                $violations[] = sprintf(
                    'The PHPCS exclude pattern `%s` is not a valid regular expression: %s (issue #714).',
                    $pattern,
                    $error ?? 'unknown PCRE error',
                );
            } elseif ($verdict) {
                $violations[] = sprintf(
                    'The PHPCS exclude pattern `%s` matches a .php file under src/Client/Cache/ (issue #714).',
                    $pattern,
                );
            }
        }

        return $violations;
    }

    /**
     * @return list<string>
     */
    private static function cacheSourcePaths(): array
    {
        $root = dirname(__DIR__, 3);
        $directory = new \RecursiveDirectoryIterator($root . '/src/Client/Cache', \FilesystemIterator::SKIP_DOTS);
        $paths = [];
        foreach (new \RecursiveIteratorIterator($directory) as $file) {
            if (!$file instanceof \SplFileInfo || !$file->isFile() || $file->getExtension() !== 'php') {
                continue;
            }
            $paths[] = ltrim(str_replace('\\', '/', substr($file->getPathname(), strlen($root))), '/');
        }
        sort($paths);

        return $paths;
    }

    /**
     * Returns true on a match, false on no match and null for an invalid regex.
     * On an invalid regex, $error receives the PCRE compile error text.
     */
    private static function phpcsPatternMatch(string $pattern, string $path, ?string &$error = null): ?bool
    {
        // Mirror PHP_CodeSniffer\Filters\Filter::shouldIgnorePath(): only
        // '\\,' becomes ',' and '*' becomes '.*'; the pattern is wrapped in
        // backtick delimiters with the 'i' flag. Backslashes are not escaped,
        // so '\\/' stays an escaped slash as in PHPCS.
        $regex = '`' . strtr($pattern, ['\\,' => ',', '*' => '.*']) . '`i';
        $warning = null;
        set_error_handler(
            static function (int $severity, string $message) use (&$warning): bool {
                if (($severity & (E_WARNING | E_NOTICE)) === 0) {
                    return false;
                }
                $warning = $message;
                return true;
            },
        );
        try {
            $result = @preg_match($regex, $path);
        } finally {
            restore_error_handler();
        }

        if ($result === false) {
            $fallback = preg_last_error_msg();
            $text = $warning ?? '';
            if (str_starts_with($text, 'preg_match(): ')) {
                $text = substr($text, strlen('preg_match(): '));
            }
            $error = $text !== '' ? $text : $fallback;
            return null;
        }

        return $result === 1;
    }
}
