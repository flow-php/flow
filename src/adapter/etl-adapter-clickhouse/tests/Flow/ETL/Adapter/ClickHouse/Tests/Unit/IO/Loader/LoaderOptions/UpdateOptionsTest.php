<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\IO\Loader\LoaderOptions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use PHPUnit\Framework\TestCase;

use function Flow\ETL\Adapter\ClickHouse\clickhouse_update_options;

final class UpdateOptionsTest extends TestCase
{
    public function test_no_key(): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'UpdateOptions needs at least one key column, for example clickhouse_update_options([\'id\']).',
            ),
        );

        // @mago-expect analysis:invalid-argument -- the check is for callers without static analysis
        clickhouse_update_options([]);
    }

    public function test_the_keys(): void
    {
        static::assertSame(['id', 'country'], clickhouse_update_options(['id', 'country'])->primaryKeys);
    }
}
