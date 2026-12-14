<?php

declare(strict_types=1);

// Finder scope matches the former phpcs.xml.dist scope, plus benchmarks/
// (issue #693). The root rector.php stays out of the style check, as it
// was under PHPCS (issue #624).
$finder = PhpCsFixer\Finder::create()
    ->in([
        __DIR__ . '/src/Client',
        __DIR__ . '/phpstan',
        __DIR__ . '/tests',
        __DIR__ . '/bin',
        __DIR__ . '/examples',
        __DIR__ . '/benchmarks',
    ])
    ->name('*.php');

// Rule set mirrors the org PHP template (ladybug-php): @PER-CS2x0 is the
// PSR-12 successor @PER-CS, @PHP8x2Migration keeps the code on supported
// constructs for the lowest supported PHP (8.2). The old Slevomat
// RequireNullCoalesceOperator rule has no php-cs-fixer equivalent and is
// dropped (issue #624).
return (new PhpCsFixer\Config())
    ->setRiskyAllowed(true)
    ->setRules([
        '@PER-CS2x0' => true,
        '@PHP8x2Migration' => true,
        'declare_strict_types' => true,
        'no_unused_imports' => true,
        'ordered_imports' => ['sort_algorithm' => 'alpha'],
        'trailing_comma_in_multiline' => ['elements' => ['arrays']],
        'phpdoc_align' => false,
        'phpdoc_separation' => false,
        'phpdoc_summary' => false,
    ])
    ->setFinder($finder);
