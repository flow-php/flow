<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Double;

use Flow\ClickHouse\Client\RowMapper;
use Flow\ClickHouse\Client\RowMapper\Context;

/**
 * @implements RowMapper<string>
 */
final class SpyRowMapper implements RowMapper
{
    /** @var list<Context> */
    public array $contexts = [];

    /** @var list<array<string, mixed>> */
    public array $rows = [];

    public function map(array $row, Context $context): string
    {
        $this->contexts[] = $context;
        $this->rows[] = $row;

        return 'mapped';
    }
}
