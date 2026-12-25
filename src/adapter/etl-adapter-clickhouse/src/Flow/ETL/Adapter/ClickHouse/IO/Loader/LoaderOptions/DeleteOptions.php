<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Loader\LoaderOptions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;

final readonly class DeleteOptions
{
    /**
     * @param non-empty-list<string> $primaryKeys the columns that find a row
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        public array $primaryKeys,
    ) {
        // @mago-expect analysis:docblock-type-contradiction,redundant-condition-given-docblock-type -- callers without static analysis
        if ($primaryKeys === []) {
            throw new InvalidArgumentException(
                'DeleteOptions needs at least one key column, for example clickhouse_delete_options([\'id\']).',
            );
        }
    }
}
