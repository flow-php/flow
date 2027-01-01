<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\ETL\Runtime\Metrics\DatasetHash;

use function json_encode;
use function strcmp;
use function usort;

use const JSON_THROW_ON_ERROR;

final class SortedDatasetHash
{
    /**
     * @return array{algorithm: string, total: array{rows: int, value: string}, partitions: list<array{partitions: array<string, ?string>, hash: array{rows: int, value: string}}>}
     */
    public static function of(DatasetHash $hash): array
    {
        $normalized = $hash->normalize();

        usort($normalized['partitions'], static fn(array $left, array $right): int => strcmp(
            json_encode($left['partitions'], JSON_THROW_ON_ERROR),
            json_encode($right['partitions'], JSON_THROW_ON_ERROR),
        ));

        return $normalized;
    }
}
