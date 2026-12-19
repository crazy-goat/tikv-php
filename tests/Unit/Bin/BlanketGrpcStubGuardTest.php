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
 * the terminal call pins the method argument with a string literal or a
 * class constant resolving to a valid method name in third position
 * (arguments are split on top-level commas only), when it uses
 * `willReturnCallback` (bodies are
 * not inspected — a callback that ignores its `$method` argument escapes
 * by design), or when it uses `willReturnOnConsecutiveCalls` (tracked
 * separately by the issue).
 *
 * The method argument may be a string literal or a class constant
 * (`self::CONST`, `static::CONST`, `parent::CONST`, `SomeClass::CONST`)
 * declared on the referenced class in the same file; the guard resolves the
 * constant to its string value. A class name resolves with PHP namespace
 * rules: a fully qualified name, a `namespace\...` relative name, the current
 * namespace, or a top-level `use` import and its alias in that namespace
 * block. A `SomeClass::CONST` reference resolves only the constant declared
 * on that class, never a same-named constant declared on another class in the
 * same file. `parent::CONST` resolves only through the parent class declared
 * in the same file; an unknown or ambiguous parent stays unresolved. A
 * non-literal or unresolvable argument (variable, expression, unknown class,
 * unknown or ambiguous parent or ambiguous constant) is reported as a
 * violation, so a stub cannot hide behind it. Constants declared in another
 * file, non-string constants, enum cases and `define()` constants stay
 * unresolved and are reported. Use imports inside a function, closure or
 * class body are not class imports and are ignored; an import in another
 * namespace block does not apply.
 *
 * The one deliberate survivor is the `alwaysServerBusy()` helper in
 * `RetryDeadlineTest`, which throws for RawGet and RawPut alike and
 * carries its justification in its docblock; only that exact statement
 * inside the `alwaysServerBusy()` method body is allow-listed below.
 *
 * @phpstan-type ConstantTable array{
 *     values: array<string, string>,
 *     classes: list<array{start: int, end: int, owner: string, namespace: string, parent: string|null}>,
 *     namespaces: list<array{start: int, end: int, namespace: string, block: int}>,
 *     imports: array<int, array<string, string>>
 * }
 * @phpstan-type Scope array{owner: string, namespace: string, parent: string|null, aliases: array<string, string>}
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

    public function testMethodCallAndPinnedWithResolveParentClassConstantsInTheSameFile(): void
    {
        $q = chr(39);
        $source = static function (string $statement, string $parent = 'StubMethods') use ($q): string {
            return "class StubMethods\n{\n"
                . "    public const CALL = " . $q . "call" . $q . ";\n"
                . "    public const OTHER = " . $q . "getStore" . $q . ";\n"
                . "    public const METHOD = " . $q . "Tso" . $q . ";\n"
                . "    public const INVALID = " . $q . "Tso-2" . $q . ";\n"
                . "}\n\n"
                . "class Local" . ($parent === '' ? '' : ' extends ' . $parent) . "\n{\n"
                . "    public function test(): void\n    {\n        " . $statement . "\n    }\n}";
        };

        $parentCall = '$grpc->method(parent::CALL)->willReturn($r);';
        $parentOther = '$grpc->method(parent::OTHER)->willReturn($r);';
        $parentMissing = '$grpc->method(parent::MISSING)->willReturn($r);';
        $pinnedParentMethod = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, parent::METHOD)->willReturn($r);';
        $pinnedParentInvalid = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, parent::INVALID)->willReturn($r);';
        $parentConstantAsPin = '$grpc->method(parent::CALL)->with($a, $b, parent::METHOD)->willReturn($r);';

        self::assertNotSame([], $this->findViolations($source($parentCall), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($parentOther), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($parentMissing), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($pinnedParentMethod), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($pinnedParentInvalid), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($parentConstantAsPin), 'tests/X.php'));

        self::assertNotSame([], $this->findViolations($source($pinnedParentMethod, 'ExternalParent'), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($pinnedParentMethod, ''), 'tests/X.php'));

        $namespaced = "namespace App;\n\n" . $source($parentOther);
        self::assertSame([], $this->findViolations($namespaced, 'tests/X.php'));

        $ambiguous = "class StubMethods\n{\n    public const METHOD = " . $q . "Tso" . $q . ";\n}\n\n"
            . "class StubMethods\n{\n    public const METHOD = " . $q . "Tso" . $q . ";\n}\n\n"
            . "class Local extends StubMethods\n{\n    public function test(): void\n    {\n        "
            . $pinnedParentMethod . "\n    }\n}";
        self::assertNotSame([], $this->findViolations($ambiguous, 'tests/X.php'));
    }

    public function testEnumCasesAndDefineConstantsStayUnresolvedAndAreReported(): void
    {
        $q = chr(39);
        $source = static function (string $prefix, string $statement): string {
            return $prefix . "\n\nclass Local\n{\n    public function test(): void\n    {\n        "
                . $statement . "\n    }\n}";
        };
        $enum = "enum StubMethods: string\n{\n"
            . "    case Other = " . $q . "getStore" . $q . ";\n"
            . "    case Tso = " . $q . "Tso" . $q . ";\n"
            . "}";
        $define = "define(" . $q . "STUB_METHOD" . $q . ", " . $q . "Tso" . $q . ");";

        $enumMethod = '$grpc->method(StubMethods::Other)->willReturn($r);';
        $enumPinned = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, StubMethods::Tso)->willReturn($r);';
        $defineMethod = '$grpc->method(STUB_METHOD)->willReturn($r);';
        $definePinned = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, STUB_METHOD)->willReturn($r);';

        self::assertNotSame([], $this->findViolations($source($enum, $enumMethod), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($enum, $enumPinned), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($define, $defineMethod), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($define, $definePinned), 'tests/X.php'));
    }

    public function testMethodCallResolvesClassConstantsOnlyFromTheReferencedClass(): void
    {
        $q = chr(39);
        $source = static function (string $statement) use ($q): string {
            return "class StubMethods\n{\n    public const NAME = " . $q . "call" . $q . ";\n}\n\n"
                . "class OtherClass\n{\n    public const NAME = " . $q . "getStore" . $q . ";\n    public const CALL = " . $q . "call" . $q . ";\n}\n\n"
                . "class Local\n{\n    private const NAME = " . $q . "getStore" . $q . ";\n\n"
                . "    public function test(): void\n    {\n        " . $statement . "\n    }\n}";
        };

        $ownClass = '$grpc->method(StubMethods::NAME)->willReturn($r);';
        $sameNameOtherClass = '$grpc->method(OtherClass::NAME)->willReturn($r);';
        $selfSameName = '$grpc->method(self::NAME)->willReturn($r);';
        $otherClassCall = '$grpc->method(OtherClass::CALL)->willReturn($r);';
        $undeclaredClass = '$grpc->method(MissingClass::NAME)->willReturn($r);';

        self::assertNotSame([], $this->findViolations($source($ownClass), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($sameNameOtherClass), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($selfSameName), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($otherClassCall), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($undeclaredClass), 'tests/X.php'));

        $localOnly = static function (string $statement) use ($q): string {
            return "class Local\n{\n    private const NAME = " . $q . "getStore" . $q . ";\n\n"
                . "    public function test(): void\n    {\n        " . $statement . "\n    }\n}";
        };
        $foreignClassSameName = '$grpc->method(SomeClass::NAME)->willReturn($r);';
        self::assertNotSame([], $this->findViolations($localOnly($foreignClassSameName), 'tests/X.php'));
    }

    public function testMethodCallResolvesNamespacedClassConstants(): void
    {
        $q = chr(39);
        $source = static function (string $statement) use ($q): string {
            return "namespace App\\Sub;\n\nclass StubMethods\n{\n"
                . "    public const NAME = " . $q . "call" . $q . ";\n"
                . "    public const OTHER = " . $q . "getStore" . $q . ";\n"
                . "    public const PIN = " . $q . "Tso" . $q . ";\n}\n\n"
                . "namespace App;\n\nclass StubMethods\n{\n"
                . "    public const NAME = " . $q . "call" . $q . ";\n"
                . "    public const OTHER = " . $q . "getStore" . $q . ";\n"
                . "    public const PIN = " . $q . "Tso" . $q . ";\n}\n\n"
                . "class Local\n{\n    private const NAME = " . $q . "getStore" . $q . ";\n\n"
                . "    public function test(): void\n    {\n        " . $statement . "\n    }\n}";
        };

        $unqualified = '$grpc->method(StubMethods::NAME)->willReturn($r);';
        $qualified = '$grpc->method(Sub\\StubMethods::NAME)->willReturn($r);';
        $qualifiedOther = '$grpc->method(Sub\\StubMethods::OTHER)->willReturn($r);';
        $fullyQualified = '$grpc->method(\\App\\StubMethods::NAME)->willReturn($r);';
        $fullyQualifiedOther = '$grpc->method(\\App\\StubMethods::OTHER)->willReturn($r);';
        $relative = '$grpc->method(namespace\\StubMethods::NAME)->willReturn($r);';
        $relativeOther = '$grpc->method(namespace\\StubMethods::OTHER)->willReturn($r);';
        $otherNamespace = '$grpc->method(Local::NAME)->willReturn($r);';
        $qualifiedPinned = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, Sub\\StubMethods::PIN)->willReturn($r);';

        self::assertNotSame([], $this->findViolations($source($unqualified), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($qualified), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($qualifiedOther), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($fullyQualified), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($fullyQualifiedOther), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($relative), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($relativeOther), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($otherNamespace), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($qualifiedPinned), 'tests/X.php'));

        $wrongNamespace = '$grpc->method(Other\\StubMethods::NAME)->willReturn($r);';
        self::assertNotSame([], $this->findViolations($source($wrongNamespace), 'tests/X.php'));
    }

    public function testMethodCallResolvesUseImportsAndAliasesPerNamespace(): void
    {
        $q = chr(39);
        $source = static function (string $statement) use ($q): string {
            return "namespace Library;\n\nclass StubMethods\n{\n"
                . "    public const NAME = " . $q . "call" . $q . ";\n"
                . "    public const OTHER = " . $q . "getStore" . $q . ";\n"
                . "    public const PIN = " . $q . "Tso" . $q . ";\n}\n\n"
                . "namespace Tests;\n\nuse Library\\StubMethods;\nuse Library\\StubMethods as Alias;\n\n"
                . "class Local\n{\n    public function test(): void\n    {\n        " . $statement . "\n    }\n}";
        };

        $importedBlanket = '$grpc->method(StubMethods::NAME)->willReturn($r);';
        $importedOther = '$grpc->method(StubMethods::OTHER)->willReturn($r);';
        $aliasBlanket = '$grpc->method(Alias::NAME)->willReturn($r);';
        $aliasOther = '$grpc->method(Alias::OTHER)->willReturn($r);';
        $aliasPinned = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, Alias::PIN)->willReturn($r);';
        $unknownAlias = '$grpc->method(NoImport::OTHER)->willReturn($r);';
        $fullyQualifiedOther = '$grpc->method(\\Library\\StubMethods::OTHER)->willReturn($r);';
        $relativeUnresolved = '$grpc->method(Library\\StubMethods::OTHER)->willReturn($r);';

        self::assertNotSame([], $this->findViolations($source($importedBlanket), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($importedOther), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($aliasBlanket), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($aliasOther), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($aliasPinned), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($unknownAlias), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($fullyQualifiedOther), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($relativeUnresolved), 'tests/X.php'));

        $twoNamespaceBlocks = "namespace Library;\n\nclass StubMethods\n{\n"
            . "    public const OTHER = " . $q . "getStore" . $q . ";\n}\n\n"
            . "namespace Tests;\n\nuse Library\\StubMethods;\n\n"
            . "class Local\n{\n    public function test(): void\n    {\n        " . $importedOther . "\n    }\n}\n\n"
            . "namespace Other;\n\n"
            . "class Foreign\n{\n    public function test(): void\n    {\n        " . $importedOther . "\n    }\n}";
        self::assertCount(1, $this->findViolations($twoNamespaceBlocks, 'tests/X.php'));
        $withoutImport = str_replace("use Library\\StubMethods;\n\n", '', $twoNamespaceBlocks);
        self::assertCount(2, $this->findViolations($withoutImport, 'tests/X.php'));

        $grouped = "namespace Library;\n\nuse Library\\StubMethods;\n\nclass StubMethods\n{\n"
            . "    public const OTHER = " . $q . "getStore" . $q . ";\n}\n\n"
            . "namespace Tests;\n\nuse Library\\{StubMethods as First, StubMethods as Second};\n\n"
            . "class Local\n{\n    public function test(): void\n    {\n        "
            . '$grpc->method(First::OTHER)->willReturn($r);' . "\n        "
            . '$grpc->method(Second::OTHER)->willReturn($r);' . "\n    }\n}";
        self::assertSame([], $this->findViolations($grouped, 'tests/X.php'));

        $bracketed = "namespace Library {\n\nclass StubMethods\n{\n"
            . "    public const OTHER = " . $q . "getStore" . $q . ";\n}\n\n}\n\n"
            . "namespace Tests {\n\nuse Library\\StubMethods as Alias;\n\n"
            . "class Local\n{\n    public function test(): void\n    {\n        "
            . '$grpc->method(Alias::OTHER)->willReturn($r);' . "\n    }\n}\n\n}";
        self::assertSame([], $this->findViolations($bracketed, 'tests/X.php'));

        $importedParent = "namespace Library;\n\nclass StubMethods\n{\n"
            . "    public const OTHER = " . $q . "getStore" . $q . ";\n}\n\n"
            . "namespace Tests;\n\nuse Library\\StubMethods as Alias;\n\n"
            . "class Local extends Alias\n{\n    public function test(): void\n    {\n        "
            . '$grpc->method(parent::OTHER)->willReturn($r);' . "\n    }\n}";
        self::assertSame([], $this->findViolations($importedParent, 'tests/X.php'));

        $closureBeforeImport = "namespace Library;\n\nclass StubMethods\n{\n"
            . "    public const OTHER = " . $q . "getStore" . $q . ";\n}\n\n"
            . "namespace Tests;\n\n\$f = function () use (\$r) { return 1; };\n\n"
            . "use Library\\StubMethods as Alias;\n\n"
            . "class Local\n{\n    public function test(): void\n    {\n        " . $aliasOther . "\n    }\n}";
        self::assertSame([], $this->findViolations($closureBeforeImport, 'tests/X.php'));

        $closureAfterImport = "namespace Library;\n\nclass StubMethods\n{\n"
            . "    public const OTHER = " . $q . "getStore" . $q . ";\n}\n\n"
            . "namespace Tests;\n\nuse Library\\StubMethods as Alias;\n\n"
            . "\$f = function () use (\$r) { return 1; };\n\n"
            . "class Local\n{\n    public function test(): void\n    {\n        " . $aliasOther . "\n    }\n}";
        self::assertSame([], $this->findViolations($closureAfterImport, 'tests/X.php'));
    }

    public function testPinnedMethodAcceptsResolvedClassConstantAndRejectsVariablesAndExpressions(): void
    {
        $q = chr(39);
        $source = static function (string $constDeclaration, string $statement): string {
            return "class X\n{\n    " . $constDeclaration . "\n\n    public function test(): void\n    {\n        " . $statement . "\n    }\n}";
        };
        $methodConst = 'private const METHOD = ' . $q . 'Tso' . $q . ';';
        $invalidConst = 'private const METHOD = ' . $q . 'Tso-2' . $q . ';';

        $selfPinned = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, self::METHOD)->willReturn($r);';
        $staticPinned = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, static::METHOD)->willReturn($r);';
        $classPinned = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, X::METHOD)->willReturn($r);';
        $variable = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, $method)->willReturn($r);';
        $expression = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, self::METHOD . ' . $q . $q . ')->willReturn($r);';
        $callExpression = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, $this->methodName())->willReturn($r);';
        $missing = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, self::MISSING)->willReturn($r);';
        $foreign = '$grpc->method(' . $q . 'call' . $q . ')->with($a, $b, OtherClass::METHOD)->willReturn($r);';

        self::assertSame([], $this->findViolations($source($methodConst, $selfPinned), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($methodConst, $staticPinned), 'tests/X.php'));
        self::assertSame([], $this->findViolations($source($methodConst, $classPinned), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($methodConst, $variable), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($methodConst, $expression), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($methodConst, $callExpression), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($methodConst, $missing), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($methodConst, $foreign), 'tests/X.php'));
        self::assertNotSame([], $this->findViolations($source($invalidConst, $selfPinned), 'tests/X.php'));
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
            if ($this->isBlanketStatement($tokens, $startIndex, $endIndex, $relativePath, $content, $constants)) {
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
     * Collect string class constants declared in the file together with the
     * token ranges of classes and namespaces, so a reference resolves only
     * against the class it names.
     *
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @return ConstantTable
     */
    private function classStringConstants(array $tokens): array
    {
        $values = [];
        $conflicts = [];
        /** @var list<array{start: int, end: int, owner: string, namespace: string, parent: string|null}> $classRanges */
        $classRanges = [];
        /** @var list<array{start: int, end: int, namespace: string, block: int}> $namespaceRanges */
        $namespaceRanges = [];
        /** @var array<int, array<string, string>> $imports */
        $imports = [];
        /** @var list<array{start: int, owner: string, namespace: string, parent: string|null, depth: int}> $classStack */
        $classStack = [];
        $namespaceStack = [];
        $braceDepth = 0;
        $pendingClass = null;
        /** @var string|null $pendingParent */
        $pendingParent = null;
        $pendingNamespaceRange = null;
        $namespace = '';
        $namespaceBlock = -1;
        $count = count($tokens);

        for ($i = 0; $i < $count; $i++) {
            if ($this->isStringStart($tokens[$i])) {
                $i = $this->stringSpanEnd($tokens, $i);
                continue;
            }
            $token = $tokens[$i];
            $id = $token['id'];

            if ($id === T_NAMESPACE) {
                $name = '';
                $j = $i + 1;
                for (; $j < $count; $j++) {
                    if ($this->isStringStart($tokens[$j])) {
                        $j = $this->stringSpanEnd($tokens, $j);
                        continue;
                    }
                    $part = $tokens[$j];
                    if ($part['id'] === ';' || $part['id'] === '{') {
                        break;
                    }
                    if (!in_array($part['id'], [T_WHITESPACE, T_COMMENT, T_DOC_COMMENT], true)) {
                        $name .= $part['text'];
                    }
                }
                if ($j < $count) {
                    $namespace = ltrim($name, '\\');
                    $namespaceBlock++;
                    $imports[$namespaceBlock] = [];
                    if ($tokens[$j]['id'] === ';') {
                        $namespaceRanges[] = ['start' => $j + 1, 'end' => $count - 1, 'namespace' => $namespace, 'block' => $namespaceBlock];
                    } else {
                        $pendingNamespaceRange = ['start' => $j + 1, 'namespace' => $namespace, 'block' => $namespaceBlock];
                    }
                }
                continue;
            }

            if ($id === T_USE) {
                $next = $this->nextSignificant($tokens, $i + 1);
                if ($next !== null && $tokens[$next]['id'] === '(') {
                    continue;
                }
                $topLevelDepth = $namespaceStack === [] ? 0 : $namespaceStack[count($namespaceStack) - 1]['depth'];
                if ($classStack === [] && $braceDepth === $topLevelDepth) {
                    [$aliases, $end] = $this->parseUseStatement($tokens, $i);
                    $imports[$namespaceBlock] = array_merge($imports[$namespaceBlock] ?? [], $aliases);
                    $i = $end;
                }
                continue;
            }

            if (in_array($id, [T_CLASS, T_INTERFACE, T_TRAIT, T_ENUM], true)) {
                $previous = $this->previousSignificant($tokens, $i - 1);
                if ($id === T_CLASS && $previous !== null && $tokens[$previous]['id'] === T_DOUBLE_COLON) {
                    continue;
                }
                $next = $this->nextSignificant($tokens, $i + 1);
                if ($next !== null && $tokens[$next]['id'] === T_STRING) {
                    $name = $tokens[$next]['text'];
                    $pendingClass = $namespace !== '' ? $namespace . '\\' . $name : $name;
                } else {
                    $pendingClass = '@anonymous#' . $i;
                }
                $pendingParent = null;
                $headerStart = $next !== null && $tokens[$next]['id'] === T_STRING ? $next + 1 : $i + 1;
                for ($j = $headerStart; $j < $count; $j++) {
                    if ($this->isStringStart($tokens[$j])) {
                        $j = $this->stringSpanEnd($tokens, $j);
                        continue;
                    }
                    if ($tokens[$j]['id'] === '{' || $tokens[$j]['id'] === ';') {
                        break;
                    }
                    if ($tokens[$j]['id'] !== T_EXTENDS) {
                        continue;
                    }
                    $parentIndex = $this->nextSignificant($tokens, $j + 1);
                    if ($parentIndex !== null && in_array($tokens[$parentIndex]['id'], [T_STRING, T_NAME_QUALIFIED, T_NAME_FULLY_QUALIFIED, T_NAME_RELATIVE], true)) {
                        $pendingParent = $this->resolveTypeName($tokens[$parentIndex]['id'], $tokens[$parentIndex]['text'], $namespace, $imports[$namespaceBlock] ?? []);
                    }
                    break;
                }
                continue;
            }

            if ($id === '{') {
                $braceDepth++;
                if ($pendingNamespaceRange !== null) {
                    $namespaceStack[] = [
                        'start' => $pendingNamespaceRange['start'],
                        'namespace' => $pendingNamespaceRange['namespace'],
                        'block' => $pendingNamespaceRange['block'],
                        'depth' => $braceDepth,
                    ];
                    $pendingNamespaceRange = null;
                }
                if ($pendingClass !== null) {
                    $classStack[] = [
                        'start' => $i,
                        'owner' => $pendingClass,
                        'namespace' => $namespace,
                        'parent' => $pendingParent,
                        'depth' => $braceDepth,
                    ];
                    $pendingClass = null;
                    $pendingParent = null;
                }
                continue;
            }

            if ($id === '}') {
                if ($classStack !== [] && $classStack[count($classStack) - 1]['depth'] === $braceDepth) {
                    $entry = array_pop($classStack);
                    $classRanges[] = [
                        'start' => $entry['start'],
                        'end' => $i,
                        'owner' => $entry['owner'],
                        'namespace' => $entry['namespace'],
                        'parent' => $entry['parent'],
                    ];
                }
                if ($namespaceStack !== [] && $namespaceStack[count($namespaceStack) - 1]['depth'] === $braceDepth) {
                    $entry = array_pop($namespaceStack);
                    $namespaceRanges[] = [
                        'start' => $entry['start'],
                        'end' => $i,
                        'namespace' => $entry['namespace'],
                        'block' => $entry['block'],
                    ];
                }
                $braceDepth--;
                continue;
            }

            if ($id !== T_CONST) {
                continue;
            }
            $equalsIndex = null;
            $constName = null;
            for ($j = $i + 1; $j < $count; $j++) {
                if ($this->isStringStart($tokens[$j])) {
                    $j = $this->stringSpanEnd($tokens, $j);
                    continue;
                }
                $partId = $tokens[$j]['id'];
                if ($partId === '=') {
                    $equalsIndex = $j;
                    break;
                }
                if (in_array($partId, [';', '{', '}', '('], true)) {
                    break;
                }
                if ($partId === T_STRING) {
                    $constName = $tokens[$j]['text'];
                }
            }
            if ($equalsIndex === null || $constName === null) {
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
            $owner = $classStack === [] ? '' : $classStack[count($classStack) - 1]['owner'];
            $key = strtolower($owner) . '::' . $constName;
            if (isset($values[$key]) && $values[$key] !== $value) {
                $conflicts[$key] = true;
                continue;
            }
            if (!isset($conflicts[$key])) {
                $values[$key] = $value;
            }
        }
        foreach (array_keys($conflicts) as $key) {
            unset($values[$key]);
        }

        return ['values' => $values, 'classes' => $classRanges, 'namespaces' => $namespaceRanges, 'imports' => $imports];
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @return array{array<string, string>, int} aliases and the index of the terminating semicolon
     */
    private function parseUseStatement(array $tokens, int $useIndex): array
    {
        $count = count($tokens);
        $parts = [];
        $end = $useIndex;
        for ($j = $useIndex + 1; $j < $count; $j++) {
            if ($this->isStringStart($tokens[$j])) {
                $j = $this->stringSpanEnd($tokens, $j);
                continue;
            }
            $end = $j;
            if ($tokens[$j]['id'] === ';') {
                break;
            }
            if (!$this->isTrivia($tokens[$j])) {
                $parts[] = $tokens[$j];
            }
        }
        if ($parts === [] || in_array($parts[0]['id'], [T_FUNCTION, T_CONST], true)) {
            return [[], $end];
        }

        $openBrace = null;
        foreach ($parts as $index => $part) {
            if ($part['id'] === '{') {
                $openBrace = $index;
                break;
            }
        }

        $aliases = [];
        if ($openBrace === null) {
            foreach ($this->splitUseItems($parts) as $item) {
                $this->addUseAlias($aliases, '', $item);
            }

            return [$aliases, $end];
        }

        $closeBrace = null;
        for ($j = $openBrace + 1; $j < count($parts); $j++) {
            if ($parts[$j]['id'] === '}') {
                $closeBrace = $j;
                break;
            }
        }
        if ($closeBrace === null) {
            return [[], $end];
        }
        $prefix = '';
        for ($j = 0; $j < $openBrace; $j++) {
            if ($parts[$j]['id'] !== T_NS_SEPARATOR) {
                $prefix .= $parts[$j]['text'];
            }
        }
        $prefix = trim($prefix, '\\');
        foreach ($this->splitUseItems(array_slice($parts, $openBrace + 1, $closeBrace - $openBrace - 1)) as $item) {
            $this->addUseAlias($aliases, $prefix, $item);
        }

        return [$aliases, $end];
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $parts
     * @return list<list<array{id: int|string, text: string, offset: int}>>
     */
    private function splitUseItems(array $parts): array
    {
        $items = [];
        $current = [];
        foreach ($parts as $part) {
            if ($part['id'] === ',') {
                if ($current !== []) {
                    $items[] = $current;
                }
                $current = [];
                continue;
            }
            if ($part['id'] === '{' || $part['id'] === '}') {
                continue;
            }
            $current[] = $part;
        }
        if ($current !== []) {
            $items[] = $current;
        }

        return $items;
    }

    /**
     * @param array<string, string> $aliases
     * @param list<array{id: int|string, text: string, offset: int}> $item
     */
    private function addUseAlias(array &$aliases, string $prefix, array $item): void
    {
        $name = '';
        $alias = null;
        $afterAs = false;
        foreach ($item as $part) {
            if ($part['id'] === T_FUNCTION || $part['id'] === T_CONST) {
                return;
            }
            if ($part['id'] === T_AS) {
                $afterAs = true;
                continue;
            }
            if ($afterAs) {
                $alias = $part['text'];
                continue;
            }
            $name .= $part['text'];
        }
        $name = trim($name, '\\');
        if ($name === '') {
            return;
        }
        $full = $prefix === '' ? $name : $prefix . '\\' . $name;
        if ($alias === null) {
            $separator = strrpos($name, '\\');
            $alias = $separator === false ? $name : substr($name, $separator + 1);
        }
        $aliases[strtolower($alias)] = $full;
    }

    /** @param list<array{id: int|string, text: string, offset: int}> $tokens */
    private function previousSignificant(array $tokens, int $index): ?int
    {
        for ($i = $index; $i >= 0; $i--) {
            if (!$this->isTrivia($tokens[$i])) {
                return $i;
            }
        }

        return null;
    }

    /**
     * @param ConstantTable $constants
     * @return Scope
     */
    private function scopeAt(array $constants, int $index): array
    {
        $namespace = '';
        $namespaceStart = -1;
        $block = -1;
        foreach ($constants['namespaces'] as $range) {
            if ($range['start'] <= $index && $index <= $range['end'] && $range['start'] > $namespaceStart) {
                $namespace = $range['namespace'];
                $namespaceStart = $range['start'];
                $block = $range['block'];
            }
        }
        $aliases = $constants['imports'][$block] ?? [];
        $owner = '';
        $ownerStart = -1;
        $parent = null;
        foreach ($constants['classes'] as $range) {
            if ($range['start'] < $index && $index < $range['end'] && $range['start'] > $ownerStart) {
                $owner = $range['owner'];
                $parent = $range['parent'];
                $ownerStart = $range['start'];
            }
        }

        return ['owner' => $owner, 'namespace' => $namespace, 'parent' => $parent, 'aliases' => $aliases];
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @return array{classId: int|string, classText: string, name: string, next: int}|null
     */
    private function parseClassConstantReference(array $tokens, int $index): ?array
    {
        $classTokenIds = [T_STRING, T_STATIC, T_NAME_QUALIFIED, T_NAME_FULLY_QUALIFIED, T_NAME_RELATIVE];
        if (!in_array($tokens[$index]['id'], $classTokenIds, true)) {
            return null;
        }
        $colonIndex = $this->nextSignificant($tokens, $index + 1);
        if ($colonIndex === null || $tokens[$colonIndex]['id'] !== T_DOUBLE_COLON) {
            return null;
        }
        $nameIndex = $this->nextSignificant($tokens, $colonIndex + 1);
        if ($nameIndex === null || $tokens[$nameIndex]['id'] !== T_STRING) {
            return null;
        }

        return [
            'classId' => $tokens[$index]['id'],
            'classText' => $tokens[$index]['text'],
            'name' => $tokens[$nameIndex]['text'],
            'next' => $nameIndex,
        ];
    }

    /**
     * @param array{classId: int|string, classText: string, name: string, next: int} $reference
     * @param ConstantTable $constants
     * @param Scope $scope
     */
    private function resolveClassConstantReference(array $reference, array $constants, array $scope): ?string
    {
        $classText = $reference['classText'];
        if (strcasecmp($classText, 'self') === 0 || strcasecmp($classText, 'static') === 0) {
            $owner = $scope['owner'];
        } elseif (strcasecmp($classText, 'parent') === 0) {
            $owner = $scope['parent'] ?? null;
            if ($owner === null || $owner === '') {
                return null;
            }
            $declarations = 0;
            foreach ($constants['classes'] as $range) {
                if (strcasecmp($range['owner'], $owner) === 0) {
                    $declarations++;
                }
            }
            if ($declarations !== 1) {
                return null;
            }
        } else {
            $owner = $this->resolveTypeName($reference['classId'], $classText, $scope['namespace'], $scope['aliases']);
        }
        if ($owner === '') {
            return null;
        }
        $key = strtolower($owner) . '::' . $reference['name'];

        return $constants['values'][$key] ?? null;
    }

    /**
     * @param array<string, string> $aliases
     */
    private function resolveTypeName(int|string $classId, string $classText, string $namespace, array $aliases): string
    {
        if ($classId === T_NAME_FULLY_QUALIFIED) {
            return ltrim($classText, '\\');
        }
        if ($classId === T_NAME_RELATIVE) {
            $rest = substr($classText, strlen('namespace\\'));

            return $namespace !== '' ? $namespace . '\\' . $rest : $rest;
        }

        $separator = strpos($classText, '\\');
        $first = $separator === false ? $classText : substr($classText, 0, $separator);
        $rest = $separator === false ? '' : substr($classText, $separator);
        $aliasKey = strtolower($first);
        if (isset($aliases[$aliasKey])) {
            return $aliases[$aliasKey] . $rest;
        }

        return $namespace !== '' ? $namespace . '\\' . $classText : $classText;
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @param ConstantTable $constants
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

            $reference = $this->parseClassConstantReference($tokens, $argumentIndex);
            if ($reference !== null) {
                $closeIndex = $this->nextSignificant($tokens, $reference['next'] + 1);
                if ($closeIndex !== null && $tokens[$closeIndex]['id'] === ')') {
                    $value = $this->resolveClassConstantReference($reference, $constants, $this->scopeAt($constants, $i));
                    if ($value !== null) {
                        if ($value === 'call' || $value === 'callAsync') {
                            $matches[] = $i;
                        }
                        continue;
                    }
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
     * @param ConstantTable $constants
     */
    private function isBlanketStatement(
        array $tokens,
        int $startIndex,
        int $endIndex,
        string $relativePath,
        string $content,
        array $constants,
    ): bool {
        $statementTokens = array_slice($tokens, $startIndex, $endIndex - $startIndex);

        $hasWillReturn = $this->hasMethodCall($statementTokens, 'willReturn');
        $hasThrow = $this->hasMethodCall($statementTokens, 'willThrowException');

        if (!$hasWillReturn && !$hasThrow) {
            return false;
        }

        if ($this->withPinsMethodLiteral($statementTokens, $constants, $this->scopeAt($constants, $startIndex))) {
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
     * @param ConstantTable $constants
     * @param Scope $scope
     */
    private function withPinsMethodLiteral(array $statementTokens, array $constants, array $scope): bool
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

        return count($args) >= 3 && $this->isMethodLiteral($args[2], $constants, $scope);
    }

    /**
     * @param list<array{id: int|string, text: string, offset: int}> $tokens
     * @param ConstantTable $constants
     * @param Scope $scope
     */
    private function isMethodLiteral(array $tokens, array $constants, array $scope): bool
    {
        $significant = [];
        foreach ($tokens as $token) {
            if (!$this->isTrivia($token)) {
                $significant[] = $token;
            }
        }
        if (count($significant) === 1 && $significant[0]['id'] === T_CONSTANT_ENCAPSED_STRING) {
            $value = $this->stringLiteralValue($significant[0]['text']);

            return $value !== null && preg_match('/^[A-Za-z_][A-Za-z0-9_]*\z/', $value) === 1;
        }
        if (count($significant) !== 3) {
            return false;
        }
        $reference = $this->parseClassConstantReference($significant, 0);
        if ($reference === null || $reference['next'] !== 2) {
            return false;
        }
        $value = $this->resolveClassConstantReference($reference, $constants, $scope);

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
