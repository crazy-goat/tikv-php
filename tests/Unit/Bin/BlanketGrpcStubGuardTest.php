<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Bin;

use PHPUnit\Framework\TestCase;

/**
 * No blanket gRPC stub may answer every RPC with one response or one
 * exception (issue #794).
 *
 * `->method('call')->willReturn($response)` (and the `callAsync` twin,
 * the chained multiline forms, and blanket `willThrowException`) hands
 * the same outcome to whichever RPC the code under test happens to send,
 * so a test that claims a specific RPC still passes when a different one
 * is sent — the class of defect #352/#779 converted in `TransactionTest`
 * and #794 swept from the rest of the suite. Converted stubs name their
 * method: `willReturnCallback` + `match` with a `default => throw` arm.
 *
 * The scan reads whole stub statements (from `->method(...)` to the
 * terminating `;` outside strings, comments and nested brackets), so
 * semicolons inside `->with(...)` arguments or callback bodies do not
 * truncate a statement, and chained forms with intervening `->with(...)`
 * lines are seen. A stub is exempt when the last `->with(...)` before
 * the terminal call pins the method argument with a string literal in third
 * position (arguments are split on top-level commas only), when it uses
 * `willReturnCallback` (bodies are
 * not inspected — a callback that ignores its `$method` argument escapes
 * by design), or when it uses `willReturnOnConsecutiveCalls` (tracked
 * separately by the issue).
 *
 * The method argument may be a string literal or a class constant
 * (`self::CONST`, `static::CONST`, `SomeClass::CONST`) declared in the
 * same file; the guard resolves the constant to its string value. A
 * non-literal or unresolvable argument (variable, expression or unknown
 * constant) is reported as a violation, so a stub cannot hide behind it.
 * Constants declared in another file and non-string constants stay
 * unresolved and are reported.
 *
 * The one deliberate survivor is the `alwaysServerBusy()` helper in
 * `RetryDeadlineTest`, which throws for RawGet and RawPut alike and
 * carries its justification in its docblock; only that exact statement
 * inside the `alwaysServerBusy()` method body is allow-listed below.
 */
final class BlanketGrpcStubGuardTest extends TestCase
{
    private const TESTS_DIR = __DIR__ . '/../../';

    public function testNoBlanketGrpcStubRemainsInTheSuite(): void
    {
        $violations = [];

        foreach ($this->phpFiles(self::TESTS_DIR) as $file) {
            $relative = $this->relativePath($file);
            if ($relative === 'tests/Unit/Bin/BlanketGrpcStubGuardTest.php') {
                continue;
            }
            foreach ($this->findViolations((string) file_get_contents($file), $relative) as $line) {
                $violations[] = $relative . ':' . $line;
            }
        }

        self::assertSame([], $violations, 'Blanket gRPC stubs remain (issue #794): ' . implode('; ', $violations));
    }

    public function testGuardCatchesTheOldShapesAndOnlyThoseShapes(): void
    {
        $q = chr(39);

        $oldSingle = '$grpc->method(' . $q . 'call' . $q . ')->willReturn($r);';
        $oldChained = '$grpc->expects($this->once())->method(' . $q . 'call' . $q . ')->with($this->anything(), $this->anything(), $this->anything())->willReturn($r);';
        $oldThrow = '$grpc->method(' . $q . 'call' . $q . ')->willThrowException($e);';
        $pinned = '$grpc->method(' . $q . 'call' . $q . ')->with(addr, svc, ' . $q . 'Tso' . $q . ')->willReturn($r);';
        $callback = '$grpc->method(' . $q . 'call' . $q . ')->willReturnCallback(fn() => $r);';
        $consecutive = '$grpc->method(' . $q . 'call' . $q . ')->willReturnOnConsecutiveCalls($a, $b);';

        self::assertNotSame([], $this->findViolations($oldSingle, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($oldChained, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($oldThrow, 'tests/X.php'));
        self::assertSame([], $this->findViolations($pinned, 'tests/X.php'));
        self::assertSame([], $this->findViolations($callback, 'tests/X.php'));
        self::assertSame([], $this->findViolations($consecutive, 'tests/X.php'));

        $survivor = '$this->grpc->method(' . $q . 'call' . $q . ')->willThrowException(new TiKvException(' . $q . 'ServerIsBusy' . $q . '));';
        $inHelper = "class X
{
    private function alwaysServerBusy(): void
    {
        " . $survivor . "
    }
}";
        self::assertSame([], $this->findViolations($inHelper, 'tests/Unit/RawKv/RetryDeadlineTest.php'));
        self::assertNotSame([], $this->findViolations($survivor, 'tests/Unit/RawKv/RetryDeadlineTest.php'));
        self::assertNotSame([], $this->findViolations($inHelper, 'tests/Unit/X.php'));
    }

    public function testAllowlistComparesDecodedStringLiteralValues(): void
    {
        $inHelper = static function (string $statement): string {
            return "class X
{
    private function alwaysServerBusy(): void
    {
        " . $statement . "
    }
}";
        };
        $path = 'tests/Unit/RawKv/RetryDeadlineTest.php';

        $doubleQuoted = '$this->grpc->method("call")->willThrowException(new TiKvException("ServerIsBusy"));';
        $mixedFirst = '$this->grpc->method("call")->willThrowException(new TiKvException(\'ServerIsBusy\'));';
        $mixedSecond = '$this->grpc->method(\'call\')->willThrowException(new TiKvException("ServerIsBusy"));';
        $escaped = '$this->grpc->method("\x63all")->willThrowException(new TiKvException("ServerIs\x42usy"));';
        $otherMethod = '$this->grpc->method("callAsync")->willThrowException(new TiKvException("ServerIsBusy"));';
        $otherMessage = '$this->grpc->method("call")->willThrowException(new TiKvException("ServerIsBusy2"));';
        $otherClass = '$this->grpc->method("call")->willThrowException(new OtherException("ServerIsBusy"));';
        $binarySingle = '$this->grpc->method(b\'call\')->willThrowException(new TiKvException(b\'ServerIsBusy\'));';
        $binaryDouble = '$this->grpc->method(B"call")->willThrowException(new TiKvException(B"ServerIsBusy"));';

        self::assertSame([], $this->findViolations($inHelper($doubleQuoted), $path));
        self::assertSame([], $this->findViolations($inHelper($mixedFirst), $path));
        self::assertSame([], $this->findViolations($inHelper($mixedSecond), $path));
        self::assertSame([], $this->findViolations($inHelper($escaped), $path));
        self::assertSame([], $this->findViolations($inHelper($binarySingle), $path));
        self::assertSame([], $this->findViolations($inHelper($binaryDouble), $path));
        self::assertNotSame([], $this->findViolations($inHelper($otherMethod), $path));
        self::assertNotSame([], $this->findViolations($inHelper($otherMessage), $path));
        self::assertNotSame([], $this->findViolations($inHelper($otherClass), $path));
    }

    public function testSemicolonInsideStringOrClosureDoesNotTruncateAStatement(): void
    {
        $q = chr(39);

        $inString = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, ' . $q . 'Tso;x' . $q . ')->willReturn($r);';
        $inClosure = '$grpc->method(' . $q . 'call' . $q . ')->with($this->callback(function ($m) { return true; }), $b, $c)->willReturn($r);';
        $interveningWith = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . '    ->with($this->anything(), $this->anything(), $this->anything())' . "\n"
            . '    ->willReturn($r);';

        self::assertNotSame([], $this->findViolations($inString, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($inClosure, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($interveningWith, 'tests/X.php'));
    }

    public function testSemicolonInsideHashCommentOrHeredocDoesNotTruncateAStatement(): void
    {
        $q = chr(39);

        $blanketHash = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . "    # keep; this comment\n"
            . '    ->with($this->anything(), $this->anything(), $this->anything())' . "\n"
            . '    ->willReturn($r);';
        $pinnedHash = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . '    ->with(addr, # keep; this, comment' . "\n"
            . '        svc, ' . $q . 'Tso' . $q . ")\n"
            . '    ->willReturn($r);';
        $blanketHeredoc = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . '    ->with($this->anything(), <<<TXT' . "\n"
            . ');' . "\n"
            . 'TXT, $c)' . "\n"
            . '    ->willReturn($r);';
        $pinnedHeredoc = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . '    ->with(addr, <<<TXT' . "\n"
            . ')(' . "\n"
            . 'TXT, ' . $q . 'Tso' . $q . ")\n"
            . '    ->willReturn($r);';
        $blanketNowdoc = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . "    ->with(\$this->anything(), <<<'TXT'\n"
            . ');' . "\n"
            . 'TXT, $c)' . "\n"
            . '    ->willReturn($r);';
        $pinnedNowdoc = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . "    ->with(addr, <<<'TXT'\n"
            . ')(' . "\n"
            . 'TXT, ' . $q . 'Tso' . $q . ")\n"
            . '    ->willReturn($r);';

        self::assertNotSame([], $this->findViolations($blanketHash, 'tests/X.php'));
        self::assertSame([], $this->findViolations($pinnedHash, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($blanketHeredoc, 'tests/X.php'));
        self::assertSame([], $this->findViolations($pinnedHeredoc, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($blanketNowdoc, 'tests/X.php'));
        self::assertSame([], $this->findViolations($pinnedNowdoc, 'tests/X.php'));
    }

    public function testWithArgumentsAreSplitOnTopLevelCommasOnly(): void
    {
        $q = chr(39);

        // Old raw comma split shifted positions after a comma inside a string.
        $commaInStringBeforePinned = '$grpc->method(' . $q . 'call' . $q . ')->with(' . $q . 'a,b' . $q . ', svc, ' . $q . 'Tso' . $q . ')->willReturn($r);';
        self::assertSame([], $this->findViolations($commaInStringBeforePinned, 'tests/X.php'));

        // Old raw comma split matched the literal inside a nested call as third arg.
        $nestedCommaBeforeUnpinned = '$grpc->method(' . $q . 'call' . $q . ')->with($a, foo($x, ' . $q . 'y' . $q . '), $this->anything())->willReturn($r);';
        self::assertNotSame([], $this->findViolations($nestedCommaBeforeUnpinned, 'tests/X.php'));

        $multilinePinned = '$grpc->method(' . $q . 'call' . $q . ")\n"
            . '    ->with(addr, svc, ' . $q . 'Tso' . $q . ")\n"
            . '    ->willReturn($r);';
        self::assertSame([], $this->findViolations($multilinePinned, 'tests/X.php'));
    }

    public function testCommentContentInWithDoesNotChangeThePinnedMethodExemption(): void
    {
        $q = chr(39);

        $commaInComment = '$grpc->method(' . $q . 'call' . $q . ')->with($a, /* , $x */ $b, ' . $q . 'Tso' . $q . ')->willReturn($r);';
        self::assertSame([], $this->findViolations($commaInComment, 'tests/X.php'));

        $parenInComment = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, ' . $q . 'Tso' . $q . ' /* ) */ )->willReturn($r);';
        self::assertSame([], $this->findViolations($parenInComment, 'tests/X.php'));

        $lineComment = '$grpc->method(' . $q . 'call' . $q . ')->with(' . "\n"
            . '    $a, // , )' . "\n"
            . '    $b, ' . $q . 'Tso' . $q . "\n"
            . ')->willReturn($r);';
        self::assertSame([], $this->findViolations($lineComment, 'tests/X.php'));

        // The comma in the comment must not shift the third argument.
        $fakePinnedInComment = '$grpc->method(' . $q . 'call' . $q . ')->with($a /* , */ $b, ' . $q . 'Tso' . $q . ', $this->anything())->willReturn($r);';
        self::assertNotSame([], $this->findViolations($fakePinnedInComment, 'tests/X.php'));
    }

    public function testWithLookupSkipsStringsCommentsAndReadsEveryChainedWith(): void
    {
        $q = chr(39);

        $secondWithPins = '$grpc->method(' . $q . 'call' . $q . ')->with($this->anything(), $this->anything(), $this->anything())'
            . '->with($a, $b, ' . $q . 'Tso' . $q . ')->willReturn($r);';
        self::assertSame([], $this->findViolations($secondWithPins, 'tests/X.php'));

        $lastWithUnpinned = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, ' . $q . 'Tso' . $q . ')'
            . '->with($this->anything(), $this->anything(), $this->anything())->willReturn($r);';
        self::assertNotSame([], $this->findViolations($lastWithUnpinned, 'tests/X.php'));

        $lastWithUnpinnedThrow = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, ' . $q . 'Tso' . $q . ')'
            . '->with($this->anything(), $this->anything(), $this->anything())->willThrowException($e);';
        self::assertNotSame([], $this->findViolations($lastWithUnpinnedThrow, 'tests/X.php'));

        $withInComment = '$grpc->method(' . $q . 'call' . $q . ') /* ->with(a, b, ' . $q . 'Tso' . $q . ') */ ->willReturn($r);';
        self::assertNotSame([], $this->findViolations($withInComment, 'tests/X.php'));

        $withInString = '$grpc->method(' . $q . 'call' . $q . ')->willReturn(' . $q . '->with(a, b, Tso)' . $q . ');';
        self::assertNotSame([], $this->findViolations($withInString, 'tests/X.php'));
    }

    public function testSurvivorAllowlistNamesOnlyTheHelperStatement(): void
    {
        $q = chr(39);

        $survivor = '$this->grpc->method(' . $q . 'call' . $q . ')->willThrowException(new TiKvException(' . $q . 'ServerIsBusy' . $q . '));';
        self::assertNotSame([], $this->findViolations($survivor, 'tests/Unit/RawKv/RetryDeadlineTest.php'));

        $otherBusy = '$this->grpc->method(' . $q . 'call' . $q . ')->willThrowException(new TiKvException(' . $q . 'ServerIsBusy' . $q . ', 1));';
        self::assertNotSame([], $this->findViolations($otherBusy, 'tests/Unit/RawKv/RetryDeadlineTest.php'));

        $otherException = '$this->grpc->method(' . $q . 'call' . $q . ')->willThrowException(new \RuntimeException(' . $q . 'ServerIsBusy' . $q . '));';
        self::assertNotSame([], $this->findViolations($otherException, 'tests/Unit/RawKv/RetryDeadlineTest.php'));
    }

    public function testSameStatementOutsideAlwaysServerBusyIsNotExempt(): void
    {
        $q = chr(39);
        $statement = '$this->grpc->method(' . $q . 'call' . $q . ')->willThrowException(new TiKvException(' . $q . 'ServerIsBusy' . $q . '));';
        $source = "class X
{
    private function alwaysServerBusy(): void
    {
        " . $statement . "
    }

    public function other(): void
    {
        " . $statement . "
    }
}";

        self::assertSame([10], $this->findViolations($source, 'tests/Unit/RawKv/RetryDeadlineTest.php'));
    }

    public function testMethodTextInsideStringOrCommentIsNotAStubStart(): void
    {
        $q = chr(39);

        self::assertSame([], $this->findViolations('$text = ' . $q . "->method('call')->willReturn(\$r)" . $q . ';', 'tests/X.php'));
        self::assertSame([], $this->findViolations('$text = "->method(' . $q . 'call' . $q . ')->willReturn($r)";', 'tests/X.php'));
        self::assertSame([], $this->findViolations('// ->method(' . $q . 'call' . $q . ')->willReturn($r);', 'tests/X.php'));
        self::assertSame([], $this->findViolations('/* ->method(' . $q . 'call' . $q . ')->willReturn($r); */', 'tests/X.php'));
        self::assertSame([], $this->findViolations('# ->method(' . $q . 'call' . $q . ')->willReturn($r);', 'tests/X.php'));
        self::assertSame([], $this->findViolations("?>" . "\n" . '->method(' . $q . 'call' . $q . ')->willReturn($r);' . "\n" . '<?php', 'tests/X.php'));
    }

    public function testKeywordsInsideStringOrCommentDoNotMakeAStatementBlanket(): void
    {
        $q = chr(39);

        $callbackWithReturnText = '$grpc->method(' . $q . 'call' . $q . ')->willReturnCallback(fn() => ' . $q . '->willReturn($r)' . $q . ');';
        self::assertSame([], $this->findViolations($callbackWithReturnText, 'tests/X.php'));

        $callbackWithThrowText = '$grpc->method(' . $q . 'call' . $q . ')->willReturnCallback(fn() => ' . $q . '->willThrowException($e)' . $q . ');';
        self::assertSame([], $this->findViolations($callbackWithThrowText, 'tests/X.php'));

        $callbackWithCommentText = '$grpc->method(' . $q . 'call' . $q . ')->willReturnCallback(fn() => $r /* ->willReturn($r) ->with(a, b, Tso) */);';
        self::assertSame([], $this->findViolations($callbackWithCommentText, 'tests/X.php'));
    }

    public function testBacktickStringsAreSkippedByTheScanner(): void
    {
        $q = chr(39);

        $blanketWithBacktick = '$grpc->method(' . $q . 'call' . $q . ')->with($this->anything(), `echo ; )`, $c)->willReturn($r);';
        self::assertNotSame([], $this->findViolations($blanketWithBacktick, 'tests/X.php'));

        $fakeWithInBacktick = '$grpc->method(' . $q . 'call' . $q . ')->willReturn(`echo ->with(a, b, ' . $q . 'Tso' . $q . ')`);';
        self::assertNotSame([], $this->findViolations($fakeWithInBacktick, 'tests/X.php'));

        $pinnedWithBacktick = '$grpc->method(' . $q . 'call' . $q . ')->with($a, `echo , )`, ' . $q . 'Tso' . $q . ')->willReturn($r);';
        self::assertSame([], $this->findViolations($pinnedWithBacktick, 'tests/X.php'));
    }

    public function testInlineHtmlRegionIsNotScannedAsPhp(): void
    {
        $q = chr(39);

        $htmlOnly = "?>\n" . '->method(' . $q . 'call' . $q . ')->willReturn($r);' . "\n" . '<?php';
        self::assertSame([], $this->findViolations($htmlOnly, 'tests/X.php'));

        $realAfterHtml = $htmlOnly . "\n" . '$grpc->method(' . $q . 'call' . $q . ')->willReturn($r);';
        self::assertCount(1, $this->findViolations($realAfterHtml, 'tests/X.php'));
    }

    public function testWithCallLookupSkipsHashCommentHeredocNowdocAndBackticks(): void
    {
        $q = chr(39);

        $fakeWithInHashComment = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, $c) # ->with(a, b, ' . $q . 'Tso' . $q . ')' . "\n"
            . '    ->willReturn($r);';
        self::assertNotSame([], $this->findViolations($fakeWithInHashComment, 'tests/X.php'));

        $fakeWithInHeredoc = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, $c)->willReturn(<<<TXT' . "\n"
            . '->with(a, b, ' . $q . 'Tso' . $q . ')' . "\n"
            . 'TXT);';
        self::assertNotSame([], $this->findViolations($fakeWithInHeredoc, 'tests/X.php'));

        $fakeWithInNowdoc = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, $c)->willReturn(<<<' . $q . 'TXT' . $q . "\n"
            . '->with(a, b, ' . $q . 'Tso' . $q . ')' . "\n"
            . 'TXT);';
        self::assertNotSame([], $this->findViolations($fakeWithInNowdoc, 'tests/X.php'));
    }

    public function testPinnedMethodLiteralAllowsUnderscoresAndDigits(): void
    {
        $q = chr(39);

        $underscore = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, ' . $q . 'get_region' . $q . ')->willReturn($r);';
        $digit = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, ' . $q . 'Tso2' . $q . ')->willReturn($r);';
        $invalid = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, ' . $q . 'Tso-2' . $q . ')->willReturn($r);';

        self::assertSame([], $this->findViolations($underscore, 'tests/X.php'));
        self::assertSame([], $this->findViolations($digit, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($invalid, 'tests/X.php'));
    }

    public function testBinaryPrefixesAndEscapedLiteralsInMethodCallsAndPins(): void
    {
        $binaryBlanketSingle = '$grpc->method(b\'call\')->willReturn($r);';
        $binaryBlanketDouble = '$grpc->method(b"call")->willReturn($r);';
        $binaryPinned = '$grpc->method(\'call\')->with($a, $b, b\'Tso\')->willReturn($r);';
        $escapedPinned = '$grpc->method(\'call\')->with($a, $b, "\x54so")->willReturn($r);';
        $escapedSuffixPinned = '$grpc->method(\'call\')->with($a, $b, "Tso\x32")->willReturn($r);';
        $invalidEscaped = '$grpc->method(\'call\')->with($a, $b, "Tso\x2d2")->willReturn($r);';
        $trailingNewline = '$grpc->method(\'call\')->with($a, $b, "Tso\x0a")->willReturn($r);';

        self::assertNotSame([], $this->findViolations($binaryBlanketSingle, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($binaryBlanketDouble, 'tests/X.php'));
        self::assertSame([], $this->findViolations($binaryPinned, 'tests/X.php'));
        self::assertSame([], $this->findViolations($escapedPinned, 'tests/X.php'));
        self::assertSame([], $this->findViolations($escapedSuffixPinned, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($invalidEscaped, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($trailingNewline, 'tests/X.php'));
    }

    public function testBinaryPrefixedInterpolatedStringsAreSkippedByTheScanner(): void
    {
        $q = chr(39);
        $stub = '$grpc->method(' . $q . 'call' . $q . ')->willReturn($r);';
        $call = '$a->method(' . $q . 'call' . $q . ')->willReturn($r)';

        $lowerBraced = '$text = b"x {' . $call . '} y";';
        $upperBraced = '$text = B"x {' . $call . '} y";';
        $lowerUnbraced = '$text = b"x $a y";';
        $upperUnbraced = '$text = B"x $a y";';

        self::assertSame([], $this->findViolations($lowerBraced, 'tests/X.php'));
        self::assertSame([], $this->findViolations($upperBraced, 'tests/X.php'));
        self::assertSame([], $this->findViolations($lowerUnbraced, 'tests/X.php'));
        self::assertSame([], $this->findViolations($upperUnbraced, 'tests/X.php'));

        self::assertSame([2], $this->findViolations($lowerBraced . "\n" . $stub, 'tests/X.php'));
        self::assertSame([2], $this->findViolations($upperBraced . "\n" . $stub, 'tests/X.php'));
        self::assertSame([2], $this->findViolations($lowerUnbraced . "\n" . $stub, 'tests/X.php'));
        self::assertSame([2], $this->findViolations($upperUnbraced . "\n" . $stub, 'tests/X.php'));
    }

    public function testMethodCallMatchesResolvesClassConstantsAndReportsUnresolvableArguments(): void
    {
        $q = chr(39);
        $source = static function (string $constDeclaration, string $statement): string {
            return "class X\n{\n    " . $constDeclaration . "\n    public function test(): void\n    {\n        " . $statement . "\n    }\n}";
        };

        $callConst = 'private const CALL = ' . $q . 'call' . $q . ';';
        $callAsyncConst = 'private const CALL_ASYNC = ' . $q . 'callAsync' . $q . ';';
        $otherConst = 'private const OTHER = ' . $q . 'getStore' . $q . ';';

        $blanketSelf = '$grpc->method(self::CALL)->willReturn($r);';
        $blanketStatic = '$grpc->method(static::CALL)->willReturn($r);';
        $blanketClass = '$grpc->method(StubMethods::CALL)->willReturn($r);';
        $blanketAsync = '$grpc->method(self::CALL_ASYNC)->willReturn($r);';
        $pinnedSelf = '$grpc->method(self::CALL)->with($a, $b, ' . $q . 'Tso' . $q . ')->willReturn($r);';
        $otherSelf = '$grpc->method(self::OTHER)->willReturn($r);';
        $missingSelf = '$grpc->method(self::MISSING)->willReturn($r);';
        $variable = '$grpc->method($method)->willReturn($r);';
        $expression = '$grpc->method($this->methodName())->willReturn($r);';

        self::assertNotSame([], $this->findViolations($source($callConst, $blanketSelf), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($callConst, $blanketStatic), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($callConst, $blanketClass), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($callAsyncConst, $blanketAsync), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($callConst, $pinnedSelf), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($otherConst, $otherSelf), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($callConst, $missingSelf), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($callConst, $variable), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($callConst, $expression), 'tests/X.php'));
    }

    public function testNullsafeCallsAreDetectedByBothScanners(): void
    {
        $q = chr(39);

        $nullsafeMethod = '$grpc?->method(' . $q . 'call' . $q . ')->willReturn($r);';
        $nullsafeTerminal = '$grpc->method(' . $q . 'call' . $q . ')?->willReturn($r);';
        $nullsafePinned = '$grpc->method(' . $q . 'call' . $q . ')?->with($a, $b, ' . $q . 'Tso' . $q . ')?->willReturn($r);';
        $nullsafeWith = '$grpc->method(' . $q . 'call' . $q . ')?->with($a, $b, ' . $q . 'Tso' . $q . ')->willReturn($r);';

        self::assertNotSame([], $this->findViolations($nullsafeMethod, 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($nullsafeTerminal, 'tests/X.php'));
        self::assertSame([], $this->findViolations($nullsafePinned, 'tests/X.php'));
        self::assertSame([], $this->findViolations($nullsafeWith, 'tests/X.php'));
    }

    public function testAllowlistedSurvivorIgnoresWhitespaceAndLineBreaks(): void
    {
        $q = chr(39);
        $statement = '$this->grpc->method(' . $q . 'call' . $q . ")\n"
            . '            ->willThrowException(new  TiKvException( ' . $q . 'ServerIsBusy' . $q . ' ));';
        $inHelper = "class X
{
    private function alwaysServerBusy(): void
    {
        " . $statement . "
    }
}";

        self::assertSame([], $this->findViolations($inHelper, 'tests/Unit/RawKv/RetryDeadlineTest.php'));
        self::assertNotSame([], $this->findViolations($statement, 'tests/Unit/RawKv/RetryDeadlineTest.php'));
    }

    public function testNestedCallsInArgumentsDoNotChangeTheResult(): void
    {
        $q = chr(39);

        $nestedPinnedWith = '$grpc->method(' . $q . 'call' . $q . ')->with($this->anything(), $this->anything(), $this->callback(fn($c) => $c->with($x, $y, ' . $q . 'Tso' . $q . ')))->willReturn($r);';
        self::assertNotSame([], $this->findViolations($nestedPinnedWith, 'tests/X.php'));

        $nestedUnpinnedWith = '$grpc->method(' . $q . 'call' . $q . ')->with($this->callback(fn($c) => $c->with($x, $y, $z)), $b, ' . $q . 'Tso' . $q . ')->willReturn($r);';
        self::assertSame([], $this->findViolations($nestedUnpinnedWith, 'tests/X.php'));

        $nestedWillReturn = '$grpc->method(' . $q . 'call' . $q . ')->willReturnCallback(fn() => $c->willReturn($r));';
        self::assertSame([], $this->findViolations($nestedWillReturn, 'tests/X.php'));

        $nestedWillThrow = '$grpc->method(' . $q . 'call' . $q . ')->willReturnCallback(fn() => $c->willThrowException($e));';
        self::assertSame([], $this->findViolations($nestedWillThrow, 'tests/X.php'));
    }

    /** @return list<int> 1-based line numbers of blanket stub statements */
    private function findViolations(string $content, string $relativePath): array
    {
        $tokens = $this->tokenize($content);
        $constants = $this->classStringConstants($tokens);
        $lines = [];

        foreach ($this->methodCallMatches($tokens, $constants) as $startIndex) {
            $endIndex = $this->statementEndIndex($tokens, $startIndex);
            if ($endIndex === null) {
                continue;
            }
            $offset = $tokens[$startIndex]['offset'];
            if ($this->isBlanketStatement($tokens, $startIndex, $endIndex, $relativePath, $content)) {
                $lines[] = substr_count(substr($content, 0, $offset), "\n") + 1;
            }
        }

        return $lines;
    }

    /**
     * @return list<array{id: int|string, text: string, offset: int}>
     */
    private function tokenize(string $content): array
    {
        $prefix = preg_match('/\A\s*<\?(?:php\b|=)/i', $content) === 1 ? '' : '<?php ';
        $tokens = [];
        $offset = -strlen($prefix);

        foreach (token_get_all($prefix . $content) as $token) {
            $id = is_array($token) ? $token[0] : $token;
            $text = is_array($token) ? $token[1] : $token;
            $tokenOffset = $offset;
            $offset += strlen($text);
            if ($tokenOffset < 0) {
                continue;
            }
            $tokens[] = ['id' => $id, 'text' => $text, 'offset' => $tokenOffset];
        }

        return $tokens;
    }

    /** @param array{id: int|string, text: string, offset: int} $token */
    private function isTrivia(array $token): bool
    {
        return in_array($token['id'], [T_WHITESPACE, T_COMMENT, T_DOC_COMMENT], true);
    }

    /** @param array{id: int|string, text: string, offset: int} $token */
    private function isStringStart(array $token): bool
    {
        return in_array($token['id'], ['"', 'b"', 'B"', '`', T_START_HEREDOC], true);
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @return int index of the last token of the string that starts at $index
     */
    private function stringSpanEnd(array $tokens, int $index): int
    {
        $id = $tokens[$index]['id'];
        $count = count($tokens);

        if (in_array($id, ['"', 'b"', 'B"', '`'], true)) {
            $endId = $id === 'b"' || $id === 'B"' ? '"' : $id;
            for ($j = $index + 1; $j < $count; $j++) {
                if ($tokens[$j]['id'] === $endId) {
                    return $j;
                }
            }

            return $count - 1;
        }

        if ($id === T_START_HEREDOC) {
            for ($j = $index + 1; $j < $count; $j++) {
                if ($tokens[$j]['id'] === T_END_HEREDOC) {
                    return $j;
                }
            }

            return $count - 1;
        }

        return $index;
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     */
    private function nextSignificant(array $tokens, int $index): ?int
    {
        $count = count($tokens);
        for ($i = $index; $i < $count; $i++) {
            if (!$this->isTrivia($tokens[$i])) {
                return $i;
            }
        }

        return null;
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @return array<string, string> string class constants declared in the file, keyed by name
     */
    private function classStringConstants(array $tokens): array
    {
        $values = [];
        $conflicts = [];
        $count = count($tokens);

        for ($i = 0; $i < $count; $i++) {
            if ($this->isStringStart($tokens[$i])) {
                $i = $this->stringSpanEnd($tokens, $i);
                continue;
            }
            if ($tokens[$i]['id'] !== T_CONST) {
                continue;
            }
            $equalsIndex = null;
            $name = null;
            for ($j = $i + 1; $j < $count; $j++) {
                if ($this->isStringStart($tokens[$j])) {
                    $j = $this->stringSpanEnd($tokens, $j);
                    continue;
                }
                $id = $tokens[$j]['id'];
                if ($id === '=') {
                    $equalsIndex = $j;
                    break;
                }
                if (in_array($id, [';', '{', '}', '('], true)) {
                    break;
                }
                if ($id === T_STRING) {
                    $name = $tokens[$j]['text'];
                }
            }
            if ($equalsIndex === null || $name === null) {
                continue;
            }
            $valueIndex = $this->nextSignificant($tokens, $equalsIndex + 1);
            if ($valueIndex === null || $tokens[$valueIndex]['id'] !== T_CONSTANT_ENCAPSED_STRING) {
                continue;
            }
            $endIndex = $this->nextSignificant($tokens, $valueIndex + 1);
            if ($endIndex === null || !in_array($tokens[$endIndex]['id'], [';', ','], true)) {
                continue;
            }
            $value = $this->stringLiteralValue($tokens[$valueIndex]['text']);
            if ($value === null) {
                continue;
            }
            if (isset($values[$name]) && $values[$name] !== $value) {
                $conflicts[$name] = true;
                continue;
            }
            if (!isset($conflicts[$name])) {
                $values[$name] = $value;
            }
        }
        foreach (array_keys($conflicts) as $name) {
            unset($values[$name]);
        }

        return $values;
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @param array<string, string> $constants
     * @return list<int> token indices of the `->` in `->method('call')` and its callAsync twin
     */
    private function methodCallMatches(array $tokens, array $constants): array
    {
        $matches = [];
        $count = count($tokens);

        for ($i = 0; $i < $count; $i++) {
            if ($this->isStringStart($tokens[$i])) {
                $i = $this->stringSpanEnd($tokens, $i);
                continue;
            }
            if (!in_array($tokens[$i]['id'], [T_OBJECT_OPERATOR, T_NULLSAFE_OBJECT_OPERATOR], true)) {
                continue;
            }
            $methodIndex = $this->nextSignificant($tokens, $i + 1);
            if ($methodIndex === null || $tokens[$methodIndex]['id'] !== T_STRING || $tokens[$methodIndex]['text'] !== 'method') {
                continue;
            }
            $openIndex = $this->nextSignificant($tokens, $methodIndex + 1);
            if ($openIndex === null || $tokens[$openIndex]['id'] !== '(') {
                continue;
            }
            $argumentIndex = $this->nextSignificant($tokens, $openIndex + 1);
            if ($argumentIndex === null || $tokens[$argumentIndex]['id'] === ')') {
                continue;
            }

            $argument = $tokens[$argumentIndex];
            if ($argument['id'] === T_CONSTANT_ENCAPSED_STRING) {
                $closeIndex = $this->nextSignificant($tokens, $argumentIndex + 1);
                if ($closeIndex === null || $tokens[$closeIndex]['id'] !== ')') {
                    $matches[] = $i;
                    continue;
                }
                $value = $this->stringLiteralValue($argument['text']);
                if ($value === 'call' || $value === 'callAsync') {
                    $matches[] = $i;
                }
                continue;
            }

            $classTokenIds = [T_STRING, T_STATIC, T_NAME_QUALIFIED, T_NAME_FULLY_QUALIFIED, T_NAME_RELATIVE];
            if (in_array($argument['id'], $classTokenIds, true)) {
                $colonIndex = $this->nextSignificant($tokens, $argumentIndex + 1);
                $nameIndex = $colonIndex === null ? null : $this->nextSignificant($tokens, $colonIndex + 1);
                $closeIndex = $nameIndex === null ? null : $this->nextSignificant($tokens, $nameIndex + 1);
                if (
                    $colonIndex !== null && $tokens[$colonIndex]['id'] === T_DOUBLE_COLON
                    && $nameIndex !== null && $tokens[$nameIndex]['id'] === T_STRING
                    && $closeIndex !== null && $tokens[$closeIndex]['id'] === ')'
                ) {
                    $name = $tokens[$nameIndex]['text'];
                    if (!array_key_exists($name, $constants)) {
                        $matches[] = $i;
                        continue;
                    }
                    $value = $constants[$name];
                    if ($value === 'call' || $value === 'callAsync') {
                        $matches[] = $i;
                    }
                    continue;
                }
            }

            $matches[] = $i;
        }

        return $matches;
    }

    private function stringLiteralValue(string $literal): ?string
    {
        if ($literal !== '' && ($literal[0] === 'b' || $literal[0] === 'B')) {
            $literal = substr($literal, 1);
        }
        $length = strlen($literal);
        if ($length < 2) {
            return null;
        }
        $quote = $literal[0];
        if (($quote !== "'" && $quote !== '"') || $literal[$length - 1] !== $quote) {
            return null;
        }
        $body = substr($literal, 1, -1);
        if ($quote === "'") {
            return strtr($body, ['\\\\' => '\\', "\\'" => "'"]);
        }

        return $this->decodeDoubleQuotedLiteral($body);
    }

    private function decodeDoubleQuotedLiteral(string $body): string
    {
        $result = '';
        $length = strlen($body);
        for ($i = 0; $i < $length; $i++) {
            if ($body[$i] !== '\\' || $i + 1 >= $length) {
                $result .= $body[$i];
                continue;
            }
            $next = $body[++$i];
            $simple = [
                'n' => "\n",
                'r' => "\r",
                't' => "\t",
                'v' => "\v",
                'e' => "\e",
                'f' => "\f",
                '\\' => '\\',
                '$' => '$',
                '"' => '"',
            ];
            if (isset($simple[$next])) {
                $result .= $simple[$next];
                continue;
            }
            if ($next === 'x' && $i + 1 < $length && ctype_xdigit($body[$i + 1])) {
                $hex = $body[++$i];
                if ($i + 1 < $length && ctype_xdigit($body[$i + 1])) {
                    $hex .= $body[++$i];
                }
                $result .= chr((int) hexdec($hex));
                continue;
            }
            if ($next >= '0' && $next <= '7') {
                $octal = $next;
                for ($digits = 1; $digits < 3 && $i + 1 < $length && $body[$i + 1] >= '0' && $body[$i + 1] <= '7'; $digits++) {
                    $octal .= $body[++$i];
                }
                $result .= chr(octdec($octal) & 0xFF);
                continue;
            }
            if ($next === 'u' && $i + 2 < $length && $body[$i + 1] === '{') {
                $close = strpos($body, '}', $i + 2);
                if ($close !== false) {
                    $hex = substr($body, $i + 2, $close - $i - 2);
                    if ($hex !== '' && ctype_xdigit($hex)) {
                        $result .= $this->utf8Codepoint((int) hexdec($hex));
                        $i = $close;
                        continue;
                    }
                }
            }
            $result .= '\\' . $next;
        }

        return $result;
    }

    private function utf8Codepoint(int $codepoint): string
    {
        if ($codepoint < 0x80) {
            return chr($codepoint);
        }
        if ($codepoint < 0x800) {
            return chr(0xC0 | ($codepoint >> 6)) . chr(0x80 | ($codepoint & 0x3F));
        }
        if ($codepoint < 0x10000) {
            return chr(0xE0 | ($codepoint >> 12)) . chr(0x80 | (($codepoint >> 6) & 0x3F)) . chr(0x80 | ($codepoint & 0x3F));
        }

        return chr(0xF0 | ($codepoint >> 18)) . chr(0x80 | (($codepoint >> 12) & 0x3F)) . chr(0x80 | (($codepoint >> 6) & 0x3F)) . chr(0x80 | ($codepoint & 0x3F));
    }

    /**
     * Token index of the terminating semicolon at bracket depth zero.
     *
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     */
    private function statementEndIndex(array $tokens, int $startIndex): ?int
    {
        $depth = 0;
        $count = count($tokens);

        for ($i = $startIndex; $i < $count; $i++) {
            if ($this->isStringStart($tokens[$i])) {
                $i = $this->stringSpanEnd($tokens, $i);
                continue;
            }
            $id = $tokens[$i]['id'];
            if (in_array($id, ['(', '[', '{'], true)) {
                $depth++;
                continue;
            }
            if (in_array($id, [')', ']', '}'], true)) {
                $depth--;
                continue;
            }
            if ($id === ';' && $depth === 0) {
                return $i;
            }
        }

        return null;
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     */
    private function isBlanketStatement(
        array $tokens,
        int $startIndex,
        int $endIndex,
        string $relativePath,
        string $content,
    ): bool {
        $statementTokens = array_slice($tokens, $startIndex, $endIndex - $startIndex);

        $hasWillReturn = $this->hasMethodCall($statementTokens, 'willReturn');
        $hasThrow = $this->hasMethodCall($statementTokens, 'willThrowException');

        if (!$hasWillReturn && !$hasThrow) {
            return false;
        }

        if ($this->withPinsMethodLiteral($statementTokens)) {
            return false;
        }

        return !$this->isAllowlistedSurvivor($relativePath, $statementTokens, $content, $tokens[$startIndex]['offset']);
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     */
    private function hasMethodCall(array $tokens, string $method): bool
    {
        return $this->directChainCallOpenParenIndices($tokens, $method) !== [];
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @return list<int> token indices of every direct `->with(` on the stub method chain
     */
    private function withCallOffsets(array $tokens): array
    {
        return $this->directChainCallOpenParenIndices($tokens, 'with');
    }

    /**
     * Token indices of the opening parentheses of direct calls on the stub
     * method chain, skipping the arguments of every call.
     *
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @return list<int> token indices of the opening parenthesis of every direct matching call
     */
    private function directChainCallOpenParenIndices(array $tokens, string $method): array
    {
        $result = [];
        $count = count($tokens);
        $i = $this->nextSignificant($tokens, 0);

        while ($i !== null && $i < $count) {
            if (!in_array($tokens[$i]['id'], [T_OBJECT_OPERATOR, T_NULLSAFE_OBJECT_OPERATOR], true)) {
                break;
            }
            $nameIndex = $this->nextSignificant($tokens, $i + 1);
            if ($nameIndex === null || $tokens[$nameIndex]['id'] !== T_STRING) {
                break;
            }
            $openIndex = $this->nextSignificant($tokens, $nameIndex + 1);
            if ($openIndex === null || $tokens[$openIndex]['id'] !== '(') {
                break;
            }
            if ($tokens[$nameIndex]['text'] === $method) {
                $result[] = $openIndex;
            }
            $closeIndex = $this->matchingCloseParen($tokens, $openIndex);
            if ($closeIndex === null) {
                break;
            }
            $i = $this->nextSignificant($tokens, $closeIndex + 1);
        }

        return $result;
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $statementTokens
     */
    private function withPinsMethodLiteral(array $statementTokens): bool
    {
        $terminal = array_merge(
            $this->directChainCallOpenParenIndices($statementTokens, 'willReturn'),
            $this->directChainCallOpenParenIndices($statementTokens, 'willThrowException'),
        );
        $limit = $terminal === [] ? count($statementTokens) : min($terminal);
        $withs = array_values(array_filter(
            $this->withCallOffsets($statementTokens),
            static fn(int $open): bool => $open < $limit,
        ));
        if ($withs === []) {
            return false;
        }
        $open = $withs[count($withs) - 1];
        $close = $this->matchingCloseParen($statementTokens, $open);
        if ($close === null) {
            return false;
        }
        $args = $this->splitTopLevelArguments($statementTokens, $open + 1, $close);

        return count($args) >= 3 && $this->isMethodLiteral($args[2]);
    }

    /** @param list<array{id: int|string, text: string, offset: int}> $tokens */
    private function isMethodLiteral(array $tokens): bool
    {
        $significant = [];
        foreach ($tokens as $token) {
            if (!$this->isTrivia($token)) {
                $significant[] = $token;
            }
        }
        if (count($significant) !== 1) {
            return false;
        }
        $token = $significant[0];

        if ($token['id'] !== T_CONSTANT_ENCAPSED_STRING) {
            return false;
        }
        $value = $this->stringLiteralValue($token['text']);

        return $value !== null && preg_match('/^[A-Za-z_][A-Za-z0-9_]*\z/', $value) === 1;
    }

    /** @param list<array{id: int|string, text: string, offset: int}> $tokens */
    private function matchingCloseParen(array $tokens, int $openIndex): ?int
    {
        $depth = 1;
        $count = count($tokens);

        for ($i = $openIndex + 1; $i < $count; $i++) {
            if ($this->isStringStart($tokens[$i])) {
                $i = $this->stringSpanEnd($tokens, $i);
                continue;
            }
            $id = $tokens[$i]['id'];
            if (in_array($id, ['(', '[', '{'], true)) {
                $depth++;
                continue;
            }
            if (in_array($id, [')', ']', '}'], true)) {
                $depth--;
                if ($depth === 0) {
                    return $i;
                }
            }
        }

        return null;
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @return list<list<array{id: int|string, text: string, offset: int}>>
     */
    private function splitTopLevelArguments(array $tokens, int $startIndex, int $endIndex): array
    {
        $result = [];
        $current = [];
        $depth = 0;

        for ($i = $startIndex; $i < $endIndex; $i++) {
            if ($this->isStringStart($tokens[$i])) {
                $spanEnd = $this->stringSpanEnd($tokens, $i);
                for ($j = $i; $j <= $spanEnd; $j++) {
                    $current[] = $tokens[$j];
                }
                $i = $spanEnd;
                continue;
            }
            $id = $tokens[$i]['id'];
            if (in_array($id, ['(', '[', '{'], true)) {
                $depth++;
            } elseif (in_array($id, [')', ']', '}'], true)) {
                $depth--;
            } elseif ($id === ',' && $depth === 0) {
                $result[] = $current;
                $current = [];
                continue;
            }
            $current[] = $tokens[$i];
        }
        $result[] = $current;

        return $result;
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @return list<string>
     */
    private function significantTokenShape(array $tokens): array
    {
        $shape = [];
        foreach ($tokens as $token) {
            if ($this->isTrivia($token)) {
                continue;
            }
            if ($token['id'] === T_CONSTANT_ENCAPSED_STRING) {
                $value = $this->stringLiteralValue($token['text']);
                $shape[] = $token['id'] . ':' . ($value ?? $token['text']);
                continue;
            }
            $shape[] = $token['id'] . ':' . $token['text'];
        }

        return $shape;
    }

    /** @param list<array{id: int|string, text: string, offset: int}> $statementTokens */
    private function isAllowlistedSurvivor(string $relativePath, array $statementTokens, string $content, int $offset): bool
    {
        if ($relativePath !== 'tests/Unit/RawKv/RetryDeadlineTest.php') {
            return false;
        }
        $expected = $this->significantTokenShape(
            $this->tokenize('->method(\'call\')->willThrowException(new TiKvException(\'ServerIsBusy\'))'),
        );
        if ($this->significantTokenShape($statementTokens) !== $expected) {
            return false;
        }
        $range = $this->methodBodyRange($content, 'alwaysServerBusy');

        return $range !== null && $offset >= $range[0] && $offset <= $range[1];
    }

    /** @return array{int, int}|null byte range of the method body braces */
    private function methodBodyRange(string $content, string $methodName): ?array
    {
        $tokens = $this->tokenize($content);
        $count = count($tokens);

        for ($i = 0; $i < $count; $i++) {
            if ($this->isStringStart($tokens[$i])) {
                $i = $this->stringSpanEnd($tokens, $i);
                continue;
            }
            if ($tokens[$i]['id'] !== T_FUNCTION) {
                continue;
            }
            $nameIndex = $this->nextSignificant($tokens, $i + 1);
            if ($nameIndex === null || $tokens[$nameIndex]['id'] !== T_STRING || $tokens[$nameIndex]['text'] !== $methodName) {
                continue;
            }
            $openIndex = null;
            for ($j = $nameIndex + 1; $j < $count; $j++) {
                if ($this->isStringStart($tokens[$j])) {
                    $j = $this->stringSpanEnd($tokens, $j);
                    continue;
                }
                if ($tokens[$j]['id'] === '{') {
                    $openIndex = $j;
                    break;
                }
                if ($tokens[$j]['id'] === ';') {
                    break;
                }
            }
            if ($openIndex === null) {
                continue;
            }
            $closeIndex = $this->matchingBrace($tokens, $openIndex);
            if ($closeIndex === null) {
                return null;
            }

            return [$tokens[$openIndex]['offset'], $tokens[$closeIndex]['offset']];
        }

        return null;
    }

    /** @param list<array{id: int|string, text: string, offset: int}> $tokens */
    private function matchingBrace(array $tokens, int $openIndex): ?int
    {
        $depth = 0;
        $count = count($tokens);

        for ($i = $openIndex; $i < $count; $i++) {
            if ($this->isStringStart($tokens[$i])) {
                $i = $this->stringSpanEnd($tokens, $i);
                continue;
            }
            if ($tokens[$i]['id'] === '{') {
                $depth++;
                continue;
            }
            if ($tokens[$i]['id'] === '}') {
                $depth--;
                if ($depth === 0) {
                    return $i;
                }
            }
        }

        return null;
    }

    /** @return list<string> */
    private function phpFiles(string $dir): array
    {
        $files = [];
        $iterator = new \RecursiveIteratorIterator(
            new \RecursiveDirectoryIterator($dir, \FilesystemIterator::SKIP_DOTS),
        );
        foreach ($iterator as $entry) {
            if ($entry instanceof \SplFileInfo && $entry->getExtension() === 'php') {
                $files[] = $entry->getPathname();
            }
        }
        sort($files);

        return $files;
    }

    private function relativePath(string $file): string
    {
        $root = realpath(__DIR__ . '/../../../');
        $real = realpath($file);

        return $real !== false && $root !== false
            ? str_replace(chr(92), '/', substr($real, strlen($root) + 1))
            : $file;
    }
}
