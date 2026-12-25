<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\IO\Loader\LoaderOptions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use PHPUnit\Framework\TestCase;

use function Flow\ETL\Adapter\ClickHouse\clickhouse_delete_options;

final class DeleteOptionsTest extends TestCase
{
    public function test_no_key(): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'DeleteOptions needs at least one key column, for example clickhouse_delete_options([\'id\']).',
            ),
        );

        // @mago-expect analysis:invalid-argument -- the check is for callers without static analysis
        clickhouse_delete_options([]);
    }

    public function test_the_keys(): void
    {
        static::assertSame(['id', 'country'], clickhouse_delete_options(['id', 'country'])->primaryKeys);
    }
}
