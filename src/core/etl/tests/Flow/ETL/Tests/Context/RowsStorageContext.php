<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\Values\Rows;
use Generator;

final class RowsStorageContext
{
    /**
     * @param Generator<CorruptedRecordException|Rows> $batches
     *
     * @throws CorruptedRecordException
     *
     * @return list<array<array-key, mixed>>
     */
    public static function rows(Generator $batches): array
    {
        $rows = [];

        foreach ($batches as $batch) {
            if ($batch instanceof CorruptedRecordException) {
                throw $batch;
            }

            foreach ($batch->toArray() as $row) {
                $rows[] = $row;
            }
        }

        return $rows;
    }
}
