<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Phpstan;

use CrazyGoat\TiKV\Client\Util\KeyOrder;

/**
 * Negative fixture for the custom PHPStan rule
 * `CrazyGoat\TiKV\Phpstan\KeyOrderComparisonRule` (issue #186) — the shapes
 * it must stay quiet on, because they are not about TiKV keys.
 *
 * Unlike `KeyOrderRuleFixture`, nothing whitelists this file: a finding here
 * is a plain PHPStan error, so widening the rule past a non-key string
 * comparison or past the plain-`string` type check fails `composer phpstan`
 * directly. The `ignoreErrors` entry for the identifier is scoped to the
 * positive fixture only — keep it that way.
 */
final class KeyOrderRuleNarrownessFixture
{
    /**
     * Names that do not read like a key, against string literals: labels,
     * messages, deadlines and log levels are ordinary strings and must stay
     * comparable with PHP's own operators.
     */
    public static function comparesNonKeyStrings(string $message, string $deadline, string $level): bool
    {
        return $message < 'z' && $deadline >= 'z' && $level <= 'z';
    }

    /**
     * A key against an `int` is a count, an offset or a limit, not a key: the
     * rule's plain-`string` type check must reject the comparison (this is
     * the shape of the call-index comparison in
     * `BatchPartialFailureException::getFirstRegionError()`).
     */
    public static function comparesKeyToInt(string $key, int $limit): bool
    {
        return $key < $limit;
    }

    /**
     * sort() with SORT_STRING is bytewise and stays quiet (issue #900).
     *
     * @param string[] $keys
     */
    public static function sortsKeysWithStringFlag(array $keys): void
    {
        sort($keys, SORT_STRING);
    }

    /**
     * ksort() with SORT_STRING stays quiet (issue #900).
     *
     * @param array<string, string> $keyValuePairs
     */
    public static function ksortsKeyValuePairsWithStringFlag(array $keyValuePairs): void
    {
        ksort($keyValuePairs, SORT_STRING);
    }

    /**
     * usort() delegating to KeyOrder::cmp() is bytewise and stays quiet
     * (issue #900).
     *
     * @param string[] $keys
     */
    public static function usortsKeysWithKeyOrderComparator(array $keys): void
    {
        usort($keys, static fn(string $a, string $b): int => KeyOrder::cmp($a, $b));
    }

    /**
     * sort() on a non-key array stays quiet even without flags: store IDs
     * are ints, labels are not TiKV keys (issue #900).
     *
     * @param int[] $regionIds
     * @param string[] $labels
     */
    public static function sortsNonKeyArrays(array $regionIds, array $labels): void
    {
        sort($regionIds);
        sort($labels);
    }
}
