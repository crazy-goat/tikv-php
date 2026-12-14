<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Bin;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Regression guard for issue #461: `bin/pick-issue.sh` must not use process
 * substitution, and the per-issue work must not fork.
 *
 * The script wedged four times at 100 % CPU for 21 h on a macOS machine.
 * The root cause was a bash 3.2 footgun, not the GitHub API: a process
 * substitution used as a loop's input keeps its file descriptor open until
 * the *enclosing* loop ends, so a few hundred lookups exhausted
 * `RLIMIT_NOFILE` (256 by default) mid-run — and once the descriptor table
 * was full, the next `fork` wedged inside the macOS post-fork handler
 * (`xpc_atfork_child` -> `setenv` -> `malloc`), where `SIGTERM` is ignored.
 *
 * Nothing in the PHP suite can observe that: the script is not PHP, and the
 * failure mode is a hang, not a wrong value. The guard is therefore a source
 * scan of the script, the same pragmatic stand-in as
 * `ExceptionMessageRedactionGuardTest` (issue #269) and
 * `NoSilentRegionDropGuardTest` (issue #187). It states the rules the fix
 * established, so a future edit cannot bring the leak or the fork storm
 * back:
 *
 *  1. **No process substitution** (`<( ... )` / `>( ... )`) anywhere. That is
 *     the leak itself, and the script has no use for it: everything it reads
 *     comes from a file or from parameter expansion.
 *  2. **The label lookup is pure parameter expansion.** The old
 *     `has_label()` compared a needle against a here-string line by line;
 *     the `case` form needs no descriptor, no fork and no subshell.
 *  3. **The wall clock is read once for the whole run**, not once per issue.
 *     `date +%s` inside the scoring loop was a fork per issue.
 *  4. **The open-file limit is raised** to 4096 — defence in depth, so a
 *     descriptor that leaks anyway cannot exhaust the table.
 *  5. **The bash version guard is present.** bash 3.2 is the interpreter the
 *     leak happened on; the script warns on it instead of failing silently.
 *
 * The scan reads the script's *code* (comments stripped), so the prose that
 * documents the rule cannot trip the rule. The comment stripper is a
 * quote-aware approximation of the shell's own rule — a `#` starts a comment
 * when it is outside quotes and at the start of a word — that also honours
 * backslash escapes outside single quotes (`\"` inside a double-quoted string
 * does not close it). testStripCommentFollowsTheShellQuotingRules() pins it.
 */
class PickIssueScriptGuardTest extends TestCase
{
    private const SCRIPT_PATH = __DIR__ . '/../../../bin/pick-issue.sh';

    public function testScriptUsesNoProcessSubstitution(): void
    {
        $code = $this->codeWithoutComments();

        self::assertStringNotContainsString(
            '<(',
            $code,
            'bin/pick-issue.sh must not use process substitution: bash 3.2 leaks its '
            . 'file descriptors inside loops and wedged four runs at 100 % CPU (issue #461). '
            . 'Read the data from a file or expand it with parameter expansion instead.',
        );
        self::assertStringNotContainsString(
            '>(',
            $code,
            'bin/pick-issue.sh must not use process substitution (issue #461).',
        );
    }

    public function testLabelLookupIsPureParameterExpansion(): void
    {
        $body = $this->functionBody('has_label');

        self::assertStringContainsString(
            'case ',
            $body,
            'has_label() must match the label with a `case` pattern, not with a read loop.',
        );

        foreach (['read', 'while', 'for ', '$(', '<(', '<<<'] as $forbidden) {
            self::assertStringNotContainsString(
                $forbidden,
                $body,
                sprintf(
                    'has_label() must not contain "%s": it needs no descriptor, no fork and '
                    . 'no subshell (issue #461).',
                    $forbidden,
                ),
            );
        }
    }

    public function testWallClockIsReadOnceForTheWholeRun(): void
    {
        $code = $this->codeWithoutComments();

        self::assertSame(
            1,
            substr_count($code, 'date +%s'),
            'The wall clock must be read once for the whole run, not once per issue (issue #461).',
        );
        self::assertStringNotContainsString(
            'date',
            $this->functionBody('score_line'),
            'score_line() must not run a date command: the caller passes the wall clock in (issue #461).',
        );
    }

    public function testFileDescriptorLimitIsRaised(): void
    {
        $code = $this->codeWithoutComments();

        self::assertStringContainsString(
            'ulimit',
            $code,
            'bin/pick-issue.sh must raise the open-file limit as defence in depth (issue #461).',
        );
        self::assertStringContainsString(
            '4096',
            $code,
            'bin/pick-issue.sh must raise the open-file limit to 4096 (issue #461).',
        );
    }

    public function testBashVersionGuardIsPresent(): void
    {
        $code = $this->codeWithoutComments();

        self::assertStringContainsString(
            'BASH_VERSINFO',
            $code,
            'bin/pick-issue.sh must detect the bash version (issue #461).',
        );
        self::assertStringContainsString(
            '-lt 4',
            $code,
            'bin/pick-issue.sh must warn when the bash version is older than 4 (issue #461).',
        );
    }

    public function testMainDeclaresTitleLocalAndReadsTheLastLineWithoutNewline(): void
    {
        $code = $this->codeWithoutComments();

        self::assertStringContainsString(
            'local number title created_at comments labels_field',
            $code,
            'main() must declare title local so the loop variable does not leak (issue #660).',
        );
        self::assertStringContainsString(
            '|| [ -n "${number:-}" ]',
            $code,
            'the issue loop must process a last line without a trailing newline (issue #660).',
        );
    }

    public function testJsonEscapeEscapesControlCharacters(): void
    {
        $body = $this->functionBody('json_escape');

        if (!function_exists('exec') || trim((string) shell_exec('command -v bash')) === '') {
            self::markTestSkipped('bash is not available in this environment.');
        }

        $script = "json_escape() {\n" . $body . "\n}\n"
            . 'x=$(printf \'a"b\\tc\\nd\\002e\\\\f\\033g\')' . "\n"
            . 'json_escape "$x"' . "\n";
        $tmp = tempnam(sys_get_temp_dir(), 'pick-issue-json-');
        self::assertNotFalse($tmp);
        try {
            file_put_contents($tmp, $script);
            $output = [];
            $exit = 0;
            exec('bash ' . escapeshellarg($tmp) . ' 2>/dev/null', $output, $exit);

            self::assertSame(0, $exit);
            self::assertSame(
                ['a\\"b\\tc\\nd\\u0002e\\\\f\\u001bg'],
                $output,
                'json_escape must escape quote, tab, newline, backslash and C0 controls (issue #660).',
            );
        } finally {
            @unlink($tmp);
        }
    }
    #[DataProvider('stripCommentProvider')]

    public function testIsoToEpochParsesAsUtcRegardlessOfTimezone(): void
    {
        $body = $this->functionBody('iso_to_epoch');

        self::assertStringContainsString('date -u -d', $body, 'GNU branch must pass -u (issue #659).');
        self::assertStringContainsString('date -u -j', $body, 'BSD branch must pass -u (issue #659).');

        // Behavioural pin: run the extracted function under a non-UTC TZ on
        // both date flavours and require the true UTC epoch.
        if (!function_exists('exec') || trim((string) shell_exec('command -v bash')) === '') {
            self::markTestSkipped('bash is not available in this environment.');
        }

        $script = "if date -d @0 +%s >/dev/null 2>&1; then DATE_GNU=1; else DATE_GNU=0; fi\n"
            . "iso_to_epoch() {\n" . $body . "\n}\n"
            . "iso_to_epoch '2026-08-09T13:28:00Z'\n";
        $tmp = tempnam(sys_get_temp_dir(), 'pick-issue-epoch-');
        self::assertNotFalse($tmp);
        try {
            file_put_contents($tmp, $script);
            $output = [];
            $exit = 0;
            exec('TZ=Europe/Warsaw bash ' . escapeshellarg($tmp) . ' 2>/dev/null', $output, $exit);

            self::assertSame(0, $exit);
            self::assertSame(
                ['1786282080'],
                $output,
                'created_at must parse as UTC under TZ=Europe/Warsaw (issue #659).',
            );
        } finally {
            @unlink($tmp);
        }
    }
    public function testEmptyMilestoneHasItsOwnExitCode(): void
    {
        $code = $this->codeWithoutComments();

        self::assertStringContainsString(
            'EXIT_MILESTONE_EMPTY=4',
            $code,
            'bin/pick-issue.sh must define exit code 4 for a milestone with no issues at all (issue #661).',
        );
        self::assertStringContainsString(
            'exit "$EXIT_MILESTONE_EMPTY"',
            $code,
            'The empty-milestone branch must exit with EXIT_MILESTONE_EMPTY (issue #661).',
        );
        self::assertStringContainsString(
            '"milestone_empty": true',
            $code,
            'The empty-milestone JSON branch must emit milestone_empty (issue #661).',
        );
        self::assertStringContainsString(
            '[ "$target_closed" -eq 0 ]',
            $code,
            'The empty-milestone branch must key on 0 open AND 0 closed issues (issue #661).',
        );
    }

    public function testEmptyMilestoneCheckPrecedesReleaseNeeded(): void
    {
        $code = $this->codeWithoutComments();

        $emptyPos = strpos($code, 'exit "$EXIT_MILESTONE_EMPTY"');
        $releasePos = strpos($code, 'exit "$EXIT_RELEASE_NEEDED"');

        self::assertNotFalse($emptyPos, 'The empty-milestone exit must exist (issue #661).');
        self::assertNotFalse($releasePos, 'The release-needed exit must exist (issue #661).');
        self::assertLessThan(
            $releasePos,
            $emptyPos,
            'A milestone with no issues at all must exit 4 before the release-needed exit 3 (issue #661).',
        );
    }

    #[DataProvider('stripCommentProvider')]
    public function testStripCommentFollowsTheShellQuotingRules(string $line, string $expected): void
    {
        self::assertSame($expected, $this->stripComment($line));
    }

    /**
     * @return iterable<string, list<string>>
     */
    public static function stripCommentProvider(): iterable
    {
        yield 'comment after code' => ['foo # bar', 'foo '];
        yield 'whole-line comment' => ['# bar', ''];
        yield 'hash inside a word' => ['echo a#b', 'echo a#b'];
        yield 'hash in a parameter expansion' => ['n=${#items[@]}', 'n=${#items[@]}'];
        yield 'hash inside double quotes' => ['echo "a # b" # c', 'echo "a # b" '];
        yield 'hash inside single quotes' => ["echo 'a # b' # c", "echo 'a # b' "];
        yield 'escaped quote inside double quotes' => [
            'echo "a \\" # b" <(cat) # c',
            'echo "a \\" # b" <(cat) ',
        ];
        yield 'escaped backslash before the closing double quote' => [
            'echo "a \\\\" # c',
            'echo "a \\\\" ',
        ];
        yield 'backslash is literal inside single quotes' => ["echo 'a \\' # c", "echo 'a \\' "];
        yield 'escaped quote outside quotes' => ['echo \\" # c', 'echo \\" '];
    }

    /**
     * The script's source with every comment removed.
     */
    private function codeWithoutComments(): string
    {
        $lines = explode("\n", $this->script());
        foreach ($lines as $index => $line) {
            $lines[$index] = $this->stripComment($line);
        }

        return implode("\n", $lines);
    }

    /**
     * The body of a shell function, without its `name() {` line and its
     * closing brace.
     */
    private function functionBody(string $name): string
    {
        $lines = explode("\n", $this->codeWithoutComments());
        $inside = false;
        $body = [];

        foreach ($lines as $line) {
            if (!$inside) {
                $inside = str_starts_with(trim($line), $name . '() {');
                continue;
            }
            if (trim($line) === '}') {
                return implode("\n", $body);
            }
            $body[] = $line;
        }

        self::fail(sprintf('Function %s() not found in bin/pick-issue.sh.', $name));
    }

    private function script(): string
    {
        $contents = file_get_contents(self::SCRIPT_PATH);
        self::assertNotFalse($contents, 'Unable to read ' . self::SCRIPT_PATH);

        return $contents;
    }

    /**
     * Cut a line at its comment: a `#` starts a comment when it is outside
     * quotes and at the start of a word. A backslash outside single quotes
     * escapes the next character.
     */
    private function stripComment(string $line): string
    {
        $length = strlen($line);
        $quote = null;

        for ($i = 0; $i < $length; $i++) {
            $char = $line[$i];

            if ($this->isEscape($char, $quote)) {
                $i++;
                continue;
            }

            if ($quote === null && $this->startsComment($line, $i)) {
                return substr($line, 0, $i);
            }

            $quote = $this->quoteAfter($char, $quote);
        }

        return $line;
    }

    private function isEscape(string $char, ?string $quote): bool
    {
        return $char === '\\' && $quote !== "'";
    }

    private function startsComment(string $line, int $index): bool
    {
        return $line[$index] === '#' && ($index === 0 || $line[$index - 1] === ' ' || $line[$index - 1] === "\t");
    }

    private function quoteAfter(string $char, ?string $quote): ?string
    {
        if ($quote !== null) {
            return $char === $quote ? null : $quote;
        }

        return $char === "'" || $char === '"' ? $char : null;
    }
}
