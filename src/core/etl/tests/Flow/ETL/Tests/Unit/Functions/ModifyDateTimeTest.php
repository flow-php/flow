<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use DateTimeImmutable;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\date_schema;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_date;
use function Flow\Types\DSL\type_datetime;

final class ModifyDateTimeTest extends FlowTestCase
{
    public function test_modify_date(): void
    {
        static::assertEquals(
            new DateTimeImmutable('2025-01-01 12:00:00 +00:00'),
            new FunctionContext(flow_context())->eval(
                ref('datetime')->modifyDateTime('noon'),
                [
                    'datetime' => type_date()->cast('2025-01-01'),
                ],
                schema(date_schema('datetime')),
            ),
        );
    }

    public function test_modify_datetime(): void
    {
        static::assertEquals(
            new DateTimeImmutable('2025-01-01 00:00:00 +00:00'),
            new FunctionContext(flow_context())->eval(
                ref('datetime')->modifyDateTime('midnight'),
                [
                    'datetime' => type_datetime()->cast('2025-01-01 10:00:23 +00:00'),
                ],
                schema(datetime_schema('datetime')),
            ),
        );
    }

    public function test_modify_using_invalid_modifier(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "string", got "integer".');

        new FunctionContext(flow_context())->eval(
            ref('datetime')->modifyDateTime(lit(1)),
            [
                'datetime' => type_datetime()->cast('2025-01-01 10:00:23 +00:00'),
            ],
            schema(datetime_schema('datetime')),
        );
    }

    public function test_a_null_modifier_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ModifyDateTime function requires non-null values');

        new FunctionContext(flow_context())->eval(
            ref('datetime')->modifyDateTime(ref('modifier')),
            [
                'datetime' => type_datetime()->cast('2025-01-01 10:00:23 +00:00'),
                'modifier' => null,
            ],
            schema(datetime_schema('datetime'), str_schema('modifier', nullable: true)),
        );
    }

    public function test_zone_of_the_reference_is_kept(): void
    {
        static::assertSame(
            'datetime<Europe/Warsaw>',
            new ReferenceResolver()
                ->resolve(ref('at')->modifyDateTime('+1 day'), schema(datetime_schema('at', zone: 'Europe/Warsaw')))
                ->returns()
                ->toString(),
        );
    }

    public function test_zone_of_a_nullable_reference_is_kept(): void
    {
        static::assertSame(
            'datetime<Europe/Warsaw>',
            new ReferenceResolver()
                ->resolve(
                    ref('at')->modifyDateTime('+1 day'),
                    schema(datetime_schema('at', nullable: true, zone: 'Europe/Warsaw')),
                )
                ->returns()
                ->toString(),
        );
    }

    public function test_non_datetime_reference_returns_utc_datetime(): void
    {
        static::assertSame(
            'datetime',
            new ReferenceResolver()
                ->resolve(ref('at')->modifyDateTime('+1 day'), schema(str_schema('at')))
                ->returns()
                ->toString(),
        );
    }
}
