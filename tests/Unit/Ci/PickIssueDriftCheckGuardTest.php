<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Ci;

use PHPUnit\Framework\TestCase;

/**
 * Guard for issue #1091: the pick-issue.sh drift check stays a mutable fetch
 * of upstream main, and its failure message plus the contributor docs tell
 * the reader how to sync the file.
 *
 * The check fetches standard/pick-issue.sh from crazy-goat/.github main on
 * every run on purpose: a pin would defeat drift detection. An upstream-only
 * change can therefore fail an unrelated pull request until this repository
 * syncs. The chosen fix is documentation and an actionable failure message,
 * not a scheduled workflow, so the message and the docs must not drift apart.
 */
final class PickIssueDriftCheckGuardTest extends TestCase
{
    private const UPSTREAM_URL = 'https://raw.githubusercontent.com/crazy-goat/.github/main/standard/pick-issue.sh';

    public function testTheDriftCheckStillFetchesUpstreamMainAndDiffsTheLocalCopy(): void
    {
        $step = $this->driftStep();

        self::assertStringContainsString(
            self::UPSTREAM_URL,
            $step,
            'The lint job must keep fetching standard/pick-issue.sh from crazy-goat/.github '
            . 'main: the mutable fetch is intentional drift detection (issue #1091).',
        );

        self::assertStringContainsString(
            'if ! diff -u "$RUNNER_TEMP/pick-issue-upstream.sh" bin/pick-issue.sh; then',
            $step,
            'The lint job must still diff the fetched upstream file against bin/pick-issue.sh '
            . 'and report a readable failure (issue #1091).',
        );
    }

    public function testTheFailureMessageTellsHowToSyncTheFile(): void
    {
        $step = $this->driftStep();

        foreach ([
            'Sync duty: copy standard/pick-issue.sh from crazy-goat/.github main over bin/pick-issue.sh exactly',
            'An upstream-only change can cause this failure.',
            'Do not pin, edit or disable this check.',
            'docs/workflow.md',
            'docs/contributing.md',
        ] as $instruction) {
            self::assertStringContainsString(
                $instruction,
                $step,
                sprintf(
                    'The pick-issue.sh drift failure message lost the sync instruction %s, so a '
                    . 'failing pull request no longer tells the contributor what to do '
                    . '(issue #1091).',
                    var_export($instruction, true),
                ),
            );
        }
    }

    public function testAFailedFetchTellsToRetryInsteadOfSync(): void
    {
        $step = $this->driftStep();

        $curlLines = $this->curlInvocationLines($step);

        self::assertCount(
            1,
            $curlLines,
            'The pick-issue.sh drift step must contain exactly one curl line; a second curl '
            . 'line could exit under set -e without the fetch-failure message (issue #1163).',
        );
        self::assertStringStartsWith(
            'if ! curl -fsSL --retry 3 --max-time 30 -o "$RUNNER_TEMP/pick-issue-upstream.sh" \\',
            trim($curlLines[0]),
            'The single curl in the pick-issue.sh drift step must be the guarded fetch, so a '
            . 'failed fetch does not exit under set -e before the retry message is printed '
            . '(issue #1150, #1163).',
        );

        foreach ([
            '::error title=pick-issue.sh fetch failed::',
            'Retry the job; this is a fetch failure, not drift.',
            'HTTP 404',
            'confirm that standard/pick-issue.sh still exists in crazy-goat/.github main',
            'Do not sync bin/pick-issue.sh for a fetch failure.',
        ] as $instruction) {
            self::assertStringContainsString(
                $instruction,
                $step,
                sprintf(
                    'The pick-issue.sh fetch failure message lost %s, so a transient fetch '
                    . 'failure is no longer distinct from drift (issue #1150, #1163).',
                    var_export($instruction, true),
                ),
            );
        }
    }

    public function testTheSyncDutyIsDocumentedWhereContributorsReadIt(): void
    {
        $workflowDoc = $this->read('docs/workflow.md');
        $contributing = $this->read('docs/contributing.md');
        $agents = $this->read('AGENTS.md');
        $faq = $this->read('docs/helpers/faq.md');

        self::assertStringContainsString(
            '## Shared standard files',
            $workflowDoc,
            'docs/workflow.md must have the "Shared standard files" section that documents '
            . 'the bin/pick-issue.sh sync duty (issue #1091).',
        );
        self::assertStringContainsString(
            'Sync duty:',
            $workflowDoc,
            'docs/workflow.md must state the sync duty for bin/pick-issue.sh (issue #1091).',
        );
        self::assertStringContainsString(
            '**Issue: CI fails with "pick-issue.sh drift"**',
            $contributing,
            'docs/contributing.md must quote the real CI error title pick-issue.sh drift in the '
            . 'troubleshooting heading (issue #1178).',
        );
        self::assertStringContainsString(
            'workflow.md#shared-standard-files',
            $contributing,
            'docs/contributing.md must link contributors to the workflow.md sync section '
            . '(issue #1091).',
        );
        self::assertStringContainsString(
            'standard/pick-issue.sh',
            $contributing,
            'docs/contributing.md must name the upstream standard file (issue #1091).',
        );
        self::assertStringContainsString(
            'standard/pick-issue.sh',
            $agents,
            'AGENTS.md must document the bin/pick-issue.sh sync duty for agents (issue #1091).',
        );
        self::assertStringContainsString(
            'pick-issue.sh fetch failed',
            $agents,
            'AGENTS.md must tell agents to retry on pick-issue.sh fetch failed instead of '
            . 'syncing bin/pick-issue.sh (issue #1163).',
        );
        self::assertStringContainsString(
            'retry the job instead',
            $agents,
            'AGENTS.md must state the retry rule for a pick-issue.sh fetch failure (issue #1163).',
        );
        self::assertStringContainsString(
            '## The pick-issue.sh drift check fails on an upstream-only change (issue #1091)',
            $faq,
            'docs/helpers/faq.md must record the upstream-only failure as a recurring pitfall '
            . '(issue #1091).',
        );
    }

    public function testAReindentedOrRenamedStepStillResolves(): void
    {
        $workflow = $this->workflowFixture(
            '    ',
            [
                'Checkout' => "      - uses: actions/checkout@v4\n",
                'Check pick-issue.sh matches the upstream standard' => "      - run: echo pick-issue.sh drift\n",
                'Lint' => "      - run: bin/lint.sh\n",
            ],
        );

        $step = $this->extractDriftStep($workflow);
        self::assertStringContainsString('echo pick-issue.sh drift', $step);

        $renamedWorkflow = $this->workflowFixture(
            '  ',
            [
                'A renamed unrelated step' => "      - run: echo other\n",
                'Fetch upstream copy' => "      - run: echo pick-issue.sh drift\n",
            ],
        );

        $renamedStep = $this->extractDriftStep($renamedWorkflow);
        self::assertStringContainsString('echo pick-issue.sh drift', $renamedStep);
    }

    public function testAMissingDriftStepFailsWithAClearMessage(): void
    {
        $workflow = $this->workflowFixture(
            '  ',
            [
                'Checkout' => "      - uses: actions/checkout@v4\n",
                'Lint' => "      - run: bin/lint.sh\n",
            ],
        );

        $this->expectException(\PHPUnit\Framework\AssertionFailedError::class);
        $this->expectExceptionMessageMatches(
            '/The CI lint job has no pick-issue\.sh drift step \(issue #1091\).*Found 2 step\(s\): "Checkout", "Lint"\./',
        );

        $this->extractDriftStep($workflow);
    }

    public function testTheCurlLineFilterCountsCurlOutsideACommandStart(): void
    {
        $step = implode("\n", [
            'echo "A moved upstream path returns HTTP 404, which curl --retry does not retry."',
            'if ! curl -fsSL -o "$RUNNER_TEMP/pick-issue-upstream.sh" \\',
            '  https://example.test/pick-issue.sh; then',
            '  exit 1',
            'fi',
            'echo ok && curl -fsSL https://example.test/second.sh',
            'out=$(curl -fsSL https://example.test/third.sh)',
            'bash -c "curl -fsSL https://example.test/fourth.sh"',
        ]);

        self::assertCount(
            4,
            $this->curlInvocationLines($step),
            'The curl line filter must count a curl after &&, in $() and in bash -c, and must '
            . 'ignore a curl named only inside an echo message.',
        );
    }

    /**
     * @return list<string>
     */
    private function curlInvocationLines(string $step): array
    {
        $lines = [];

        foreach (preg_split('/\R/', $step) ?: [] as $line) {
            if (preg_match('/^\s*#/', $line) === 1) {
                continue;
            }

            $searchable = $line;
            if (preg_match('/^\s*(?:echo|printf)\b/', $line) === 1) {
                $searchable = preg_replace('/"(?:[^"\\\\]|\\\\.)*"|\'[^\']*\'/', '', $line) ?? $line;
            }

            if (preg_match('/(?<![\w-])curl\b/', $searchable) === 1) {
                $lines[] = $line;
            }
        }

        return $lines;
    }

    private function driftStep(): string
    {
        return $this->driftStepFrom($this->read('.github/workflows/ci.yml'));
    }

    private function driftStepFrom(string $workflow): string
    {
        $lintJob = $this->lintJobFrom($workflow);
        $expectedName = 'Check pick-issue.sh matches the upstream standard';
        $steps = $this->lintSteps($lintJob);

        $candidates = [];
        foreach ($steps as $step) {
            if (str_contains($step['body'], 'pick-issue.sh')) {
                $candidates[] = $step;
            }
        }

        if (count($candidates) > 1) {
            $named = array_values(array_filter(
                $candidates,
                static fn(array $step): bool => $step['name'] === $expectedName,
            ));
            if (count($named) === 1) {
                $candidates = $named;
            }
        }

        if (count($candidates) !== 1) {
            $names = array_map(
                static fn(array $step): string => sprintf('"%s"', $step['name']),
                $steps,
            );
            self::fail(sprintf(
                'The CI lint job has no pick-issue.sh drift step (issue #1091): expected one step '
                . 'whose body mentions pick-issue.sh, usually named "%s". Found %d step(s): %s.',
                $expectedName,
                count($steps),
                $names === [] ? 'none' : implode(', ', $names),
            ));
        }

        return $candidates[0]['body'];
    }

    private function lintJobFrom(string $workflow): string
    {
        $lines = preg_split('/\R/', $workflow) ?: [];
        $body = [];
        $jobIndent = null;

        foreach ($lines as $line) {
            if ($jobIndent === null) {
                if (preg_match('/^( *)lint:\s*$/', $line, $matches) === 1) {
                    $jobIndent = strlen($matches[1]);
                }
                continue;
            }

            if (trim($line) !== '' && $this->leadingSpaces($line) <= $jobIndent) {
                break;
            }
            $body[] = $line;
        }

        if ($jobIndent === null) {
            self::fail('The CI workflow has no lint job block (issue #1091).');
        }

        return implode("\n", $body);
    }

    /**
     * @return list<array{name: string, body: string}>
     */
    private function lintSteps(string $lintJob): array
    {
        $lines = preg_split('/\R/', $lintJob) ?: [];
        $steps = [];
        $name = null;
        $body = [];
        $stepIndent = 0;

        foreach ($lines as $line) {
            if (preg_match('/^( *)- name:\s*(.*)$/', $line, $matches) === 1) {
                $indent = strlen($matches[1]);
                if ($name === null || $indent <= $stepIndent) {
                    if ($name !== null) {
                        $steps[] = ['name' => $name, 'body' => implode("\n", $body)];
                    }
                    $name = trim($matches[2]);
                    $body = [];
                    $stepIndent = $indent;
                    continue;
                }
            }

            if ($name === null) {
                continue;
            }

            if (trim($line) !== '' && $this->leadingSpaces($line) <= $stepIndent) {
                $steps[] = ['name' => $name, 'body' => implode("\n", $body)];
                $name = null;
                $body = [];
                continue;
            }

            $body[] = $line;
        }

        if ($name !== null) {
            $steps[] = ['name' => $name, 'body' => implode("\n", $body)];
        }

        return $steps;
    }

    private function leadingSpaces(string $line): int
    {
        return strlen($line) - strlen(ltrim($line, ' '));
    }

    /**
     * @param array<string, string> $steps
     */
    private function workflowFixture(string $jobIndent, array $steps): string
    {
        $workflow = "jobs:\n"
            . $jobIndent . "lint:\n"
            . $jobIndent . "  runs-on: ubuntu-latest\n"
            . $jobIndent . "  steps:\n";

        foreach ($steps as $name => $tail) {
            $workflow .= $jobIndent . "    - name: " . $name . "\n" . $jobIndent . "  " . $tail;
        }

        return $workflow . "  other:\n    runs-on: ubuntu-latest\n";
    }

    private function extractDriftStep(string $workflow): string
    {
        $step = (new \ReflectionMethod(self::class, 'driftStepFrom'))->invoke($this, $workflow);
        if (!is_string($step)) {
            self::fail('Expected driftStepFrom() to return the drift step body as a string.');
        }

        return $step;
    }

    private function read(string $file): string
    {
        $path = dirname(__DIR__, 3) . '/' . $file;
        self::assertFileExists($path, sprintf('Expected %s to exist', $path));

        $contents = file_get_contents($path);
        self::assertNotFalse($contents, sprintf('Unable to read %s', $path));

        return $contents;
    }
}
