<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Support;

use CrazyGoat\TiKV\Client\Util\KeyRedactorInterface;

/**
 * A redactor that counts how often it was asked to redact a key.
 *
 * Passed to the component under test through its `keyRedactor`
 * constructor argument (issue #811), so no process-global state is
 * involved and tests stay order-independent.
 */
final class SpyKeyRedactor implements KeyRedactorInterface
{
    public int $calls = 0;

    /** @var list<string> */
    public array $keys = [];

    public function redactKey(string $key): string
    {
        $this->calls++;
        $this->keys[] = $key;

        return 'redacted(' . $key . ')';
    }
}
