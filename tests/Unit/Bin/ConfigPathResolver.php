<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Bin;

/**
 * Resolves constant path expressions used in lint configs to normalised
 * absolute paths (issue #1161).
 *
 * Supported forms: string literals, `__DIR__`, the concatenation operator
 * `.`, parentheses, and `dirname(<expr>[, <levels>])`. Any other expression
 * resolves to `null`.
 */
final class ConfigPathResolver
{
    public static function resolve(string $expression, string $baseDir): ?string
    {
        $tokens = [];
        foreach (token_get_all('<?php ' . $expression) as $token) {
            if (is_array($token)) {
                if ($token[0] === T_OPEN_TAG || $token[0] === T_WHITESPACE) {
                    continue;
                }
                if (in_array($token[0], [T_COMMENT, T_DOC_COMMENT], true)) {
                    return null;
                }
                $tokens[] = [$token[0], $token[1]];
                continue;
            }
            $tokens[] = $token;
        }

        $index = 0;
        $value = self::parseConcat($tokens, $index, $baseDir);
        if ($value === null || $index !== count($tokens)) {
            return null;
        }

        return self::normalise($value);
    }

    public static function normalise(string $path): string
    {
        $path = str_replace('\\', '/', $path);
        $prefix = str_starts_with($path, '/') ? '/' : '';
        $parts = [];
        foreach (explode('/', $path) as $part) {
            if ($part === '' || $part === '.') {
                continue;
            }
            if ($part === '..') {
                if ($parts !== [] && end($parts) !== '..') {
                    array_pop($parts);
                } elseif ($prefix === '') {
                    $parts[] = '..';
                }
                continue;
            }
            $parts[] = $part;
        }

        return $prefix . implode('/', $parts);
    }

    /**
     * @param list<array{0: int, 1: string}|string> $tokens
     */
    private static function parseConcat(array $tokens, int &$index, string $baseDir): ?string
    {
        $value = self::parsePrimary($tokens, $index, $baseDir);
        if ($value === null) {
            return null;
        }

        while ($index < count($tokens) && $tokens[$index] === '.') {
            $index++;
            $next = self::parsePrimary($tokens, $index, $baseDir);
            if ($next === null) {
                return null;
            }
            $value .= $next;
        }

        return $value;
    }

    /**
     * @param list<array{0: int, 1: string}|string> $tokens
     */
    private static function parsePrimary(array $tokens, int &$index, string $baseDir): ?string
    {
        if ($index >= count($tokens)) {
            return null;
        }

        $token = $tokens[$index];

        if (is_string($token)) {
            if ($token !== '(') {
                return null;
            }
            $index++;
            $value = self::parseConcat($tokens, $index, $baseDir);
            if ($value === null || ($tokens[$index] ?? null) !== ')') {
                return null;
            }
            $index++;

            return $value;
        }

        if ($token[0] === T_DIR) {
            $index++;

            return $baseDir;
        }

        if ($token[0] === T_CONSTANT_ENCAPSED_STRING) {
            $index++;

            return self::unquote($token[1]);
        }

        if ($token[0] === T_STRING && strtolower($token[1]) === 'dirname') {
            $index++;
            if (($tokens[$index] ?? null) !== '(') {
                return null;
            }
            $index++;
            $value = self::parseConcat($tokens, $index, $baseDir);
            if ($value === null) {
                return null;
            }
            $levels = 1;
            if (($tokens[$index] ?? null) === ',') {
                $index++;
                $levelToken = $tokens[$index] ?? null;
                if (!is_array($levelToken) || $levelToken[0] !== T_LNUMBER) {
                    return null;
                }
                $levels = (int) $levelToken[1];
                $index++;
            }
            if (($tokens[$index] ?? null) !== ')') {
                return null;
            }
            $index++;

            return dirname($value, max(1, $levels));
        }

        return null;
    }

    private static function unquote(string $literal): string
    {
        $quote = $literal[0];
        $body = substr($literal, 1, -1);
        if ($quote === "'") {
            return str_replace(["\\'", '\\\\'], ["'", '\\'], $body);
        }

        return stripcslashes($body);
    }
}
