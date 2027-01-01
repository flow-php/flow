<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\IO\Extractor\Split;

final readonly class UndescribedSplit implements Split
{
    public function bytes(): int
    {
        return 1;
    }
}
