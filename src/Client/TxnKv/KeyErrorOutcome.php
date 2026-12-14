<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Client\TxnKv;

use CrazyGoat\Proto\Kvrpcpb\Deadlock;
use CrazyGoat\Proto\Kvrpcpb\LockInfo;

/**
 * The mapper's decision for one KeyError (issue #847): the winning
 * {@see KeyErrorOutcomeKind} plus its payload. `detail` is the raw server
 * string for Abort/Retryable (handlers sanitise through their existing
 * exception paths), the variant tag for Named, and the key-free
 * describer text for Unknown — never key material.
 */
final readonly class KeyErrorOutcome
{
    public function __construct(
        public KeyErrorOutcomeKind $kind,
        public ?LockInfo $locked = null,
        public ?Deadlock $deadlock = null,
        public string $detail = '',
    ) {
    }
}