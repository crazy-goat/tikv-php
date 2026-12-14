<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\Exception;

use CrazyGoat\TiKV\Client\Util\KeyRedactor;
use CrazyGoat\TiKV\Client\Util\KeyRedactorInterface;

/**
 * A V2 keyspace codec received a key belonging to another keyspace or a
 * malformed key prefix.
 */
final class KeyOutOfBoundsException extends TiKvException
{
    public static function forKey(string $key, ?KeyRedactorInterface $keyRedactor = null): self
    {
        return new self('API V2 key is outside the configured keyspace: '
            . ($keyRedactor ?? KeyRedactor::shared())->redactKey($key));
    }
}
