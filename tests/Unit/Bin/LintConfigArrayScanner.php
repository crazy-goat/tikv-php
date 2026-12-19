<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Bin;

/**
 * Extracts the top-level items of every `-><method>([...])` array literal
 * from PHP source at token level (issue #1161, #1186).
 *
 * Call detection and array slicing use `token_get_all()`, so method-call
 * syntax inside string literals, comments, heredocs or nowdocs is opaque and
 * cannot start a call or end the array. Nested arrays and calls stay one item
 * and only top-level commas split items.
 */
final class LintConfigArrayScanner
{
    /**
     * @return list<string>|null All items across matching calls, or null when
     *     the source has no `-><method>([...])` call
     */
    public static function itemsAfterCall(string $config, string $method): ?array
    {
        $tokens = token_get_all($config);
        $count = count($tokens);
        $found = false;
        $items = [];
        $i = 0;
        while ($i < $count) {
            $token = $tokens[$i];
            if (
                !is_array($token)
                || !in_array($token[0], [T_OBJECT_OPERATOR, T_NULLSAFE_OBJECT_OPERATOR], true)
            ) {
                $i++;
                continue;
            }

            $nameIndex = self::nextNonTrivia($tokens, $i + 1);
            $nameToken = $tokens[$nameIndex] ?? null;
            if (!is_array($nameToken) || $nameToken[0] !== T_STRING || $nameToken[1] !== $method) {
                $i++;
                continue;
            }

            $openIndex = self::nextNonTrivia($tokens, $nameIndex + 1);
            if (($tokens[$openIndex] ?? null) !== '(') {
                $i++;
                continue;
            }

            $arrayIndex = self::nextNonTrivia($tokens, $openIndex + 1);
            if (($tokens[$arrayIndex] ?? null) !== '[') {
                $i++;
                continue;
            }

            $parsed = self::parseArray($tokens, $arrayIndex);
            if ($parsed === null) {
                $i++;
                continue;
            }

            $found = true;
            foreach ($parsed['items'] as $item) {
                $items[] = $item;
            }
            $i = $parsed['next'];
        }

        return $found ? $items : null;
    }

    /**
     * @param list<array{0: int, 1: string, 2: int}|string> $tokens
     */
    private static function nextNonTrivia(array $tokens, int $index): int
    {
        $count = count($tokens);
        while ($index < $count) {
            $token = $tokens[$index];
            if (
                is_array($token)
                && in_array($token[0], [T_WHITESPACE, T_COMMENT, T_DOC_COMMENT], true)
            ) {
                $index++;
                continue;
            }

            return $index;
        }

        return $count;
    }

    /**
     * @param list<array{0: int, 1: string, 2: int}|string> $tokens
     * @return array{items: list<string>, next: int}|null
     */
    private static function parseArray(array $tokens, int $openIndex): ?array
    {
        $count = count($tokens);
        $depth = 0;
        $current = '';
        $items = [];
        for ($i = $openIndex + 1; $i < $count; $i++) {
            $token = $tokens[$i];
            if (is_array($token)) {
                if ($token[0] === T_COMMENT || $token[0] === T_DOC_COMMENT) {
                    continue;
                }
                $current .= $token[1];
                continue;
            }
            if (in_array($token, ['[', '(', '{'], true)) {
                $depth++;
                $current .= $token;
                continue;
            }
            if (in_array($token, [']', ')', '}'], true)) {
                if ($token === ']' && $depth === 0) {
                    $item = trim($current);
                    if ($item !== '') {
                        $items[] = $item;
                    }

                    return ['items' => $items, 'next' => $i + 1];
                }
                if ($depth > 0) {
                    $depth--;
                }
                $current .= $token;
                continue;
            }
            if ($token === ',' && $depth === 0) {
                $item = trim($current);
                if ($item !== '') {
                    $items[] = $item;
                }
                $current = '';
                continue;
            }
            $current .= $token;
        }

        return null;
    }
}
