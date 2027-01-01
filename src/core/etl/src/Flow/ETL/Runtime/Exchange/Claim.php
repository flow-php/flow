<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Exchange;

use SensitiveParameter;

final readonly class Claim
{
    public function __construct(
        public int $index,
        #[SensitiveParameter]
        public string $envelope,
    ) {}
}
