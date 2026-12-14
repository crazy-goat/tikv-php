<?php

declare(strict_types=1);

use Rector\Config\RectorConfig;
use Rector\Set\ValueObject\SetList;

return RectorConfig::configure()
    ->withPaths([
        __DIR__ . '/src/Client',
        __DIR__ . '/phpstan',
        __DIR__ . '/tests',
        __DIR__ . '/examples',
        __DIR__ . '/benchmarks',
    ])
    ->withPhpVersion(\Rector\ValueObject\PhpVersion::PHP_82)
    ->withPhpSets(php82: true)
    ->withSets([
        SetList::DEAD_CODE,
        SetList::CODE_QUALITY,
        SetList::TYPE_DECLARATION,
        SetList::PRIVATIZATION,
    ])
    // Rector 2.6 has no safe transform for these two test classes: every
    // rule chain it proposes for their setUp()-initialised properties breaks
    // them — ReadOnlyPropertyRector + RemoveUnusedPrivateMethodRector leaves
    // the props uninitialised ("must not be accessed before initialization"),
    // and PrivatizeFinalClassMethodRector makes setUp() private, which
    // PHPUnit rejects with a fatal "must be protected" error. Skip wholesale
    // rather than adopt a broken transform (see issue #485).
    ->withSkip([
        __DIR__ . '/tests/Unit/RawKv/RegionResolverBinaryKeyTest.php',
        __DIR__ . '/tests/Unit/Region/RegionRangeClipperTest.php',
    ]);
