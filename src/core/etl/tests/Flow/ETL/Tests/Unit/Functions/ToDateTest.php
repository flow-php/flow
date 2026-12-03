<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use DateTimeImmutable;
use DateTimeZone;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\to_date;

final class ToDateTest extends FlowTestCase
{
    public function test_null_value_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ToDate function requires non-null values');

        new FunctionContext(flow_context())->eval(
            to_date(ref('value')),
            ['value' => null],
            schema(str_schema('value', nullable: true)),
        );
    }

    public function test_null_format_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ToDate function requires non-null values');

        new FunctionContext(flow_context())->eval(
            to_date(ref('value'), ref('format')),
            ['value' => '2024-01-01', 'format' => null],
            schema(str_schema('value'), str_schema('format', nullable: true)),
        );
    }

    public function test_string_rows_are_all_converted(): void
    {
        $rows = array_to_rows([['value' => '2024-01-01'], ['value' => '2024-01-02']], schema(str_schema('value')));

        static::assertEquals(
            [
                new DateTimeImmutable('2024-01-01 00:00:00', new DateTimeZone('UTC')),
                new DateTimeImmutable('2024-01-02 00:00:00', new DateTimeZone('UTC')),
            ],
            new ReferenceResolver()
                ->resolve(to_date(ref('value')), $rows->schema())
                ->eval($rows, flow_context()->backend())
                ->values(),
        );
    }

    public function test_int_rows_are_all_converted(): void
    {
        $rows = array_to_rows([['value' => 1_704_067_200], ['value' => 1_704_153_600]], schema(int_schema('value')));

        static::assertEquals(
            [
                new DateTimeImmutable('2024-01-01 00:00:00', new DateTimeZone('UTC')),
                new DateTimeImmutable('2024-01-02 00:00:00', new DateTimeZone('UTC')),
            ],
            new ReferenceResolver()
                ->resolve(to_date(ref('value')), $rows->schema())
                ->eval($rows, flow_context()->backend())
                ->values(),
        );
    }

    public function test_date_time_rows_are_all_converted(): void
    {
        $rows = array_to_rows([
            ['value' => new DateTimeImmutable('2024-01-01 10:20:30', new DateTimeZone('UTC'))],
            ['value' => new DateTimeImmutable('2024-01-02 10:20:30', new DateTimeZone('UTC'))],
        ], schema(datetime_schema('value')));

        static::assertEquals(
            [
                new DateTimeImmutable('2024-01-01 00:00:00', new DateTimeZone('UTC')),
                new DateTimeImmutable('2024-01-02 00:00:00', new DateTimeZone('UTC')),
            ],
            new ReferenceResolver()
                ->resolve(to_date(ref('value')), $rows->schema())
                ->eval($rows, flow_context()->backend())
                ->values(),
        );
    }

    public function test_date_time_to_date(): void
    {
        static::assertEquals(
            new DateTimeImmutable('2020-01-01 00:00:00', new DateTimeZone('UTC')),
            new FunctionContext(flow_context())->eval(
                to_date(ref('date_time')),
                ['date_time' => new DateTimeImmutable('2020-01-01 12:43:23', new DateTimeZone('UTC'))],
                schema(datetime_schema('date_time')),
            ),
        );
    }

    public function test_int_to_date_time(): void
    {
        static::assertEquals(
            new DateTimeImmutable('2020-01-01 00:00:00', new DateTimeZone('UTC')),
            new FunctionContext(flow_context())->eval(
                to_date(ref('int')),
                [
                    'int' => (int) new DateTimeImmutable('2020-01-01 10:11:11', new DateTimeZone('UTC'))->format('U'),
                ],
                schema(int_schema('int')),
            ),
        );
    }

    public function test_string_to_date_time(): void
    {
        static::assertEquals(
            new DateTimeImmutable('2020-01-01 00:00:00', new DateTimeZone('UTC')),
            new FunctionContext(flow_context())->eval(
                to_date(ref('string'), 'Y-m-d H:i:s'),
                [
                    'string' => '2020-01-01 10:08:00',
                ],
                schema(str_schema('string')),
            ),
        );
    }
}
