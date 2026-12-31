<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Phpstan;

use PhpParser\Node;
use PhpParser\Node\Expr\BinaryOp\Greater;
use PhpParser\Node\Expr\BinaryOp\GreaterOrEqual;
use PhpParser\Node\Expr\BinaryOp\Smaller;
use PhpParser\Node\Expr\BinaryOp\SmallerOrEqual;
use PhpParser\Node\Expr\FuncCall;
use PHPStan\Analyser\Scope;
use PHPStan\Rules\Rule;
use PHPStan\Rules\RuleErrorBuilder;

/**
 * Forbids PHP's relational operators (`<`, `<=`, `>`, `>=`) between two
 * key-like strings, so TiKV keys can never be ordered numerically by
 * accident (issue #186). The same goes for `sort()`/`ksort()`/`rsort()`/`krsort()` on a
 * key-like array without `SORT_STRING` and for `usort()` with a raw
 * `<=>` comparator (issue #900): default sort flags compare numeric
 * strings numerically, which is the same wrong order for TiKV keys.
 *
 * PHP 8 compares two strings bytewise *except* when both operands are
 * "numeric strings", in which case it compares them numerically. TiKV always
 * compares keys bytewise, so `"20" > "100"` is the wrong answer and
 * `"007" == "7"` is not an identity. All key ordering must therefore go
 * through {@see \CrazyGoat\TiKV\Client\Util\KeyOrder}.
 *
 * The rule is deliberately narrow so that ordinary (non-key) string
 * comparisons elsewhere in the tree stay legal:
 *
 * - both operand types must be plain `string` (an `int|string` such as an
 *   array key or a call index is not a key — that is the shape of
 *   `BatchPartialFailureException::getFirstRegionError()`, which picks the
 *   minimum *call index* and must keep using `<`);
 * - both operands must be key-like, meaning a name reading like a key
 *   (`$startKey`, `$region->endKey`, `$prefix`, …) or a string literal, so
 *   comparisons of two label/message/host strings are not touched. Requiring
 *   *both* sides is what keeps the rule quiet on non-key string comparisons;
 *   the residual blind spots (function results and array elements, which have
 *   no name to narrow on) are listed on
 *   {@see KeyOrderComparisonHeuristic::isKeyLikeOperand()}.
 *
 * The decision logic lives in {@see KeyOrderComparisonHeuristic}. Registered
 * once in `phpstan.neon` (a `services:` entry carrying the `phpstan.rules.rule`
 * tag) — do NOT also list the class under `rules:`, which registers a second
 * instance and reports every finding twice.
 *
 * The rule is tested by `composer phpstan` itself, in both directions: the
 * fixture in `tests/Unit/Phpstan/KeyOrderRuleFixture.php` holds the
 * comparison shapes it must flag and is whitelisted by an `ignoreErrors`
 * entry with `reportUnmatched: true`, so the run fails with `ignore.unmatched`
 * if the rule ever stops firing, while
 * `tests/Unit/Phpstan/KeyOrderRuleNarrownessFixture.php` holds the shapes it
 * must stay quiet on and is not whitelisted at all, so widening the rule
 * fails the run too. Nothing can instantiate this class in the `Unit` suite —
 * see {@see KeyOrderComparisonHeuristic}.
 *
 * Debugging: PHPStan's result cache is not keyed on custom-rule source, so
 * after editing this file run `vendor/bin/phpstan clear-result-cache`, or the
 * next run may serve stale results and the rule looks like it does not fire.
 *
 * @implements Rule<Node\Expr>
 */
final class KeyOrderComparisonRule implements Rule
{
    private const OPERATORS = [
        Greater::class => '>',
        GreaterOrEqual::class => '>=',
        Smaller::class => '<',
        SmallerOrEqual::class => '<=',
    ];

    public function getNodeType(): string
    {
        // The rule also checks sort()/ksort()/rsort()/krsort()/usort() calls (issue #900),
        // which are FuncCall nodes, not BinaryOp — so it subscribes to the
        // common Expr parent and filters by instanceof first thing. The
        // instanceof guards are cheap; PHPStan still visits every node, but
        // only relational ops and plain function calls do further work.
        return Node\Expr::class;
    }

    public function processNode(Node $node, Scope $scope): array
    {
        if ($node instanceof FuncCall) {
            return $this->checkSortCall($node, $scope);
        }

        if (
            !$node instanceof Greater
            && !$node instanceof GreaterOrEqual
            && !$node instanceof Smaller
            && !$node instanceof SmallerOrEqual
        ) {
            return [];
        }

        if (
            !$scope->getType($node->left)->isString()->yes()
            || !$scope->getType($node->right)->isString()->yes()
        ) {
            return [];
        }

        if (
            !KeyOrderComparisonHeuristic::isKeyLikeOperand($node->left)
            || !KeyOrderComparisonHeuristic::isKeyLikeOperand($node->right)
        ) {
            return [];
        }

        $operator = self::OPERATORS[$node::class] ?? '<';

        return [
            RuleErrorBuilder::message(sprintf(
                'Relational operator "%s" between two key-like strings is a numeric comparison '
                . 'when both are numeric strings (PHP), while TiKV orders keys bytewise '
                . '("20" > "100" is false in PHP, true in TiKV) — use '
                . 'CrazyGoat\TiKV\Client\Util\KeyOrder::%s() instead (issue #186).',
                $operator,
                KeyOrderComparisonHeuristic::helperMethodFor($operator),
            ))
                ->identifier(KeyOrderComparisonHeuristic::IDENTIFIER)
                ->line($node->getStartLine())
                ->build(),
        ];
    }

    /**
     * sort()/ksort() on a key-like array without SORT_STRING order numeric
     * strings numerically, exactly like the relational operators above
     * (issue #900). usort() has no flags argument; its risk shape is a
     * comparator ordering by a raw PHP comparison. Both stay quiet unless the array
     * argument itself reads like a key array, by the same name heuristic
     * as the comparison check.
     *
     * @return array<int, \PHPStan\Rules\RuleError>
     */
    private function checkSortCall(FuncCall $node, Scope $scope): array
    {
        $function = KeyOrderComparisonHeuristic::sortFunctionName($node);
        if (!in_array($function, ['sort', 'ksort', 'rsort', 'krsort', 'usort'], true)) {
            return [];
        }

        $args = $node->getArgs();
        $arrayArg = KeyOrderComparisonHeuristic::argumentAt($args, 0, 'array');
        if (!$arrayArg instanceof \PhpParser\Node\Arg) {
            return [];
        }

        if (!KeyOrderComparisonHeuristic::isKeyLikeOperand($arrayArg->value)) {
            return [];
        }

        if (!$scope->getType($arrayArg->value)->isArray()->yes()) {
            return [];
        }

        if ($function === 'usort') {
            $comparator = KeyOrderComparisonHeuristic::argumentAt($args, 1, 'value_compare_func');
            if (!KeyOrderComparisonHeuristic::usortComparatorUsesPhpComparison($comparator)) {
                return [];
            }

            $message = 'usort() on a key array with a raw PHP comparison comparator orders numeric '
                . 'strings numerically, while TiKV orders keys bytewise — compare with '
                . 'CrazyGoat\TiKV\Client\Util\KeyOrder::cmp() instead (issue #900).';
        } else {
            $flagsArg = KeyOrderComparisonHeuristic::argumentAt($args, 1, 'flags');
            if ($flagsArg instanceof \PhpParser\Node\Arg && KeyOrderComparisonHeuristic::isSortStringFlag($flagsArg->value)) {
                return [];
            }

            $message = sprintf(
                '%s() on a key array without exactly SORT_STRING orders numeric strings numerically, '
                . 'while TiKV orders keys bytewise ("20" sorts before "100" numerically) — '
                . ('pass SORT_STRING or use ' . \CrazyGoat\TiKV\Client\Util\KeyOrder::class . ' instead (issue #900).'),
                $function,
            );
        }

        return [
            RuleErrorBuilder::message($message)
                ->identifier(KeyOrderComparisonHeuristic::SORT_IDENTIFIER)
                ->line($node->getStartLine())
                ->build(),
        ];
    }
}
