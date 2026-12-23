<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use DateTime;
use DateTimeImmutable;
use DateTimeInterface;
use DateTimeZone;
use Flow\ETL\Foundation\Exception\EvaluationException;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\ToTimeZone;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\Context\ScalarFunctionFixtures;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\Types\Exception\InvalidArgumentException as TypesInvalidArgumentException;

use function Flow\ETL\DSL\date_schema;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\to_timezone;

final class ToTimeZoneTest extends FlowTestCase
{
    public function test_abbreviation_zone_is_refused(): void
    {
        $this->expectException(TypesInvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Time zone "PST" cannot be a datetime column zone, use an IANA name like "Europe/Warsaw", "UTC" or an offset "+HH:MM"',
        );

        to_timezone(lit(new DateTimeImmutable('2020-01-01')), 'PST');
    }

    public function test_casting_date_time_pst_to_utc_time_zone(): void
    {
        // @mago-ignore analysis:mixed-assignment
        $result = new FunctionContext(flow_context())->eval(
            to_timezone(
                lit(new DateTimeImmutable('2020-01-01 00:00:00', new DateTimeZone('PST'))),
                new DateTimeZone('UTC'),
            ),
            [],
            schema(),
        );
        static::assertInstanceOf(DateTimeInterface::class, $result);
        static::assertSame('2020-01-01 08:00:00.000000', $result->format('Y-m-d H:i:s.u'));
    }

    public function test_casting_date_time_pst_to_utc_time_zone_from_string_tz(): void
    {
        // @mago-ignore analysis:mixed-assignment
        $result = new FunctionContext(flow_context())->eval(
            to_timezone(lit(new DateTimeImmutable('2020-01-01 00:00:00', new DateTimeZone('PST'))), 'UTC'),
            [],
            schema(),
        );
        static::assertInstanceOf(DateTimeInterface::class, $result);
        static::assertSame('2020-01-01 08:00:00.000000', $result->format('Y-m-d H:i:s.u'));
    }

    public function test_does_not_mutate_a_datetime(): void
    {
        $value = new DateTime('2020-01-01 00:00:00 UTC');

        new FunctionContext(flow_context())->eval(to_timezone(lit($value), 'Europe/Warsaw'), [], schema());

        static::assertSame('UTC', $value->getTimezone()->getName());
    }

    public function test_with_children_keeps_the_zone(): void
    {
        $function = to_timezone(ref('at'), 'Europe/Warsaw');

        static::assertSame(
            'datetime<Europe/Warsaw>',
            $function->withChildren($function->children())->returns()->toString(),
        );
    }

    public function test_null_value_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ToTimeZone function requires non-null values');

        new FunctionContext(flow_context())->eval(
            to_timezone(ref('at'), 'UTC'),
            [
                'at' => null,
            ],
            schema(str_schema('at', nullable: true)),
        );
    }

    public function test_describe_round_trips(): void
    {
        $context = new FunctionContext();
        $function = new ToTimeZone(ref('datetime'), 'Europe/Warsaw');
        $rebuilt = DescribeRoundTrip::rebuilt($function);
        $rows = ScalarFunctionFixtures::rows(new PhpBackend());
        $schema = ScalarFunctionFixtures::schema();

        static::assertSame($context->exported($function, $rows, $schema), $context->exported($rebuilt, $rows, $schema));
    }

    public function test_a_null_in_a_datetime_column_is_refused_at_its_row(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIsOrContains('ToTimeZone function requires non-null values (row 1)');

        new FunctionContext(flow_context())->column(
            to_timezone(ref('at'), 'UTC'),
            [['at' => new DateTimeImmutable('2026-01-01 00:00:00')], ['at' => null]],
            schema(datetime_schema('at', nullable: true)),
        );
    }

    public function test_a_null_in_a_date_column_is_refused_at_its_row(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIs('ToTimeZone function requires non-null values (row 1)');

        new FunctionContext(flow_context())->column(
            to_timezone(ref('at'), 'UTC'),
            [['at' => new DateTimeImmutable('2026-01-01')], ['at' => null]],
            schema(date_schema('at', nullable: true)),
        );
    }

    public function test_a_value_that_is_not_a_datetime_is_refused_at_its_row(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIs('Expected type "object<DateTimeInterface>", got "string". (row 1)');

        new FunctionContext(flow_context())->column(
            to_timezone(ref('at'), 'UTC'),
            [['at' => null], ['at' => 'not a datetime']],
            schema(str_schema('at', nullable: true)),
        );
    }
}
