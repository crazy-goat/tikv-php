<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Region;

use PHPUnit\Framework\TestCase;

/**
 * Issue #669: every request path must build its Kvrpcpb\Context through
 * RegionContextFactory, which is the only place that knows how to carry
 * the transaction priority (and the other context fields) onto the wire.
 * A hand-built new Context() elsewhere silently resets the priority
 * to Normal — the defect class behind issue #336 — and nothing in the
 * behavioural suite would notice, because such a request still succeeds.
 *
 * This guard reads the sources and fails if new Context( appears in
 * src/Client anywhere outside RegionContextFactory (the factory itself
 * is allowlisted by path; its two construction sites are the reviewed
 * ones). The same pragmatic stand-in pattern as
 * NoSilentRegionDropGuardTest.
 */
final class NoHandBuiltContextGuardTest extends TestCase
{
    private const SRC_DIR = __DIR__ . '/../../../src/Client';

    /** @var list<string> Files allowed to construct a Context directly. */
    private const ALLOWLIST = [
        'Region/RegionContextFactory.php',
    ];

    public function testNoHandBuiltContextOutsideRegionContextFactory(): void
    {
        $offenders = [];

        foreach ($this->phpFiles(self::SRC_DIR) as $file) {
            $relative = str_replace(self::SRC_DIR . '/', '', $file);
            if (in_array($relative, self::ALLOWLIST, true)) {
                continue;
            }

            $source = file_get_contents($file);
            self::assertNotFalse($source, 'Unable to read ' . $file);
            if (preg_match('/new\s+Context\s*\(/', $source) === 1) {
                $offenders[] = $relative;
            }
        }

        self::assertSame(
            [],
            $offenders,
            'Build Kvrpcpb\\Context through RegionContextFactory; a hand-built '
            . 'Context drops the transaction priority (issue #669). Offenders: '
            . implode(', ', $offenders),
        );
    }

    public function testRegionContextFactoryStillBuildsContexts(): void
    {
        // Anti-vacuity pin: the allowlisted file must still contain the two
        // reviewed construction sites, so an empty src/Client scan or a
        // moved factory cannot turn this guard green by accident.
        $source = file_get_contents(self::SRC_DIR . '/Region/RegionContextFactory.php');
        self::assertNotFalse($source);
        self::assertSame(2, preg_match_all('/new\s+Context\s*\(/', $source));
    }

    /** @return list<string> */
    private function phpFiles(string $dir): array
    {
        $files = [];
        $iterator = new \RecursiveIteratorIterator(
            new \RecursiveDirectoryIterator($dir, \FilesystemIterator::SKIP_DOTS),
        );
        foreach ($iterator as $file) {
            if ($file->isFile() && str_ends_with($file->getFilename(), '.php')) {
                $files[] = $file->getPathname();
            }
        }
        sort($files);

        return $files;
    }
}
