<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Column;

use Closure;
use DateInterval;
use DateTimeImmutable;
use DateTimeZone;
use Dom\HTMLDocument;
use Dom\HTMLElement;
use Flow\ETL\Foundation\Exception\ColumnMismatchException;
use Flow\ETL\Foundation\Exception\EvaluationException;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\SchemaMismatchException;
use Flow\ETL\Foundation\Hash\HashAlgorithm;
use Flow\ETL\Foundation\NativePHPRandomValueGenerator;
use Flow\ETL\Kernels\Bucketing\HashBucketing;
use Flow\ETL\Tests\Context\FrameContext;
use Flow\ETL\Tests\Double\ForeignColumnStub;
use Flow\ETL\Tests\Double\ForeignTypeDefinition;
use Flow\ETL\Tests\Double\PrefixingCodecStub;
use Flow\ETL\Tests\Double\TrailingZerosCodecStub;
use Flow\ETL\Tests\Fixtures\Enum\BackedStringEnum;
use Flow\ETL\Tests\Mother\ColumnMother;
use Flow\ETL\Tests\Mother\DateIntervalMother;
use Flow\ETL\Tests\Mother\RowsMother;
use Flow\ETL\Tests\Mother\XmlMother;
use Flow\ETL\Values\Column\Column;
use Flow\ETL\Values\Column\Frame\Codec;
use Flow\ETL\Values\Column\Frame\FloeException;
use Flow\ETL\Values\Column\Frame\NoopCodec;
use Flow\ETL\Values\Column\Php\ConstantColumn;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Column\Physical\HtmlDocumentPhysical;
use Flow\ETL\Values\Column\Physical\HtmlElementPhysical;
use Flow\ETL\Values\Column\ValueColumn;
use Flow\ETL\Values\Grouping\KeyEncoder;
use Flow\ETL\Values\NullsOrder;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Flow\ETL\Values\Schema\Definition;
use Flow\ETL\Values\Sort\RowOrder;
use Flow\ETL\Values\Sort\SortColumn;
use Flow\ETL\Values\SortOrder;
use Flow\Types\Type\Comparison\Operator;
use Flow\Types\Value\Json;
use Flow\Types\Value\Uuid;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use stdClass;
use UnitEnum;

use function array_map;
use function bin2hex;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\date_schema;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\enum_schema;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\html_element_schema;
use function Flow\ETL\DSL\html_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\null_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\structure_schema;
use function Flow\ETL\DSL\time_schema;
use function Flow\ETL\DSL\time_zone_schema;
use function Flow\ETL\DSL\uuid_schema;
use function Flow\ETL\DSL\xml_element_schema;
use function Flow\ETL\DSL\xml_schema;
use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_html_element;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_null;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function memory_get_peak_usage;
use function memory_get_usage;
use function memory_reset_peak_usage;
use function pack;
use function range;
use function substr;
use function substr_replace;

final class PhpBackendTest extends TestCase
{
    /**
     * @return Generator<string, array{Definition<mixed>, mixed, mixed}>
     */
    public static function definitions(): Generator
    {
        $structure = type_structure([
            'id' => type_integer(),
            'note' => structure_element('note', type_optional(type_string()), optional: true),
            'tag' => type_optional(type_string()),
        ]);

        yield 'integer' => [int_schema('a'), '5', 5];
        yield 'float' => [float_schema('a'), 1.5, 1.5];
        yield 'boolean' => [bool_schema('a'), true, true];
        yield 'string' => [str_schema('a'), 'text', 'text'];
        yield 'datetime' => [
            datetime_schema('a'),
            '2024-01-02 03:04:05.123456',
            new DateTimeImmutable('2024-01-02 03:04:05.123456 UTC'),
        ];
        yield 'datetime in the column zone' => [
            datetime_schema('a', zone: 'Europe/Warsaw'),
            new DateTimeImmutable('2024-01-02 03:04:05.5 UTC'),
            new DateTimeImmutable('2024-01-02 04:04:05.5', new DateTimeZone('Europe/Warsaw')),
        ];
        yield 'datetime one microsecond before the epoch' => [
            datetime_schema('a'),
            new DateTimeImmutable('@-0.000001'),
            new DateTimeImmutable('1969-12-31 23:59:59.999999 UTC'),
        ];
        yield 'datetime one and a half seconds before the epoch' => [
            datetime_schema('a'),
            new DateTimeImmutable('@-1.500000'),
            new DateTimeImmutable('1969-12-31 23:59:58.5 UTC'),
        ];
        yield 'date east of UTC keeps its calendar day' => [
            date_schema('a'),
            new DateTimeImmutable('2024-03-05 00:30:00', new DateTimeZone('Asia/Tokyo')),
            new DateTimeImmutable('2024-03-05 00:00:00 UTC'),
        ];
        yield 'date before the epoch' => [
            date_schema('a'),
            new DateTimeImmutable('1969-12-29 00:00:00 UTC'),
            new DateTimeImmutable('1969-12-29 00:00:00 UTC'),
        ];
        yield 'time folds days into hours' => [
            time_schema('a'),
            DateIntervalMother::of('P1DT2H3M4S', 0.25, 1),
            DateIntervalMother::of('PT26H3M4S', 0.25, 1),
        ];
        yield 'uuid' => [
            uuid_schema('a'),
            '6c2f1d4e-8b3a-4c5d-9e6f-0a1b2c3d4e5f',
            new Uuid('6c2f1d4e-8b3a-4c5d-9e6f-0a1b2c3d4e5f'),
        ];
        yield 'timezone' => [time_zone_schema('a'), 'Europe/Warsaw', new DateTimeZone('Europe/Warsaw')];
        yield 'json object' => [json_schema('a'), '{"a":1}', Json::fromString('{"a":1}')];
        yield 'json list' => [json_schema('a'), [1, 2], Json::fromString('[1,2]')];
        yield 'enum' => [enum_schema('a', BackedStringEnum::class), 'one', BackedStringEnum::one];
        yield 'xml' => [xml_schema('a'), '<root><a>1</a></root>', XmlMother::document('<root><a>1</a></root>')];
        yield 'xml element' => [
            xml_element_schema('a'),
            XmlMother::document('<root><a>1</a></root>')->documentElement,
            XmlMother::document('<root><a>1</a></root>')->documentElement,
        ];
        yield 'list with a null element' => [
            list_schema('a', type_list(type_optional(type_integer()))),
            [1, null, 3],
            [1, null, 3],
        ];
        yield 'list of datetimes in the column zone' => [
            list_schema('a', type_list(type_datetime('Europe/Warsaw'))),
            [new DateTimeImmutable('2024-01-02 03:04:05 UTC')],
            [new DateTimeImmutable('2024-01-02 04:04:05', new DateTimeZone('Europe/Warsaw'))],
        ];
        yield 'map with a null value' => [
            map_schema('a', type_map(type_string(), type_optional(type_integer()))),
            ['x' => 1, 'y' => null],
            ['x' => 1, 'y' => null],
        ];
        yield 'structure with every element' => [
            structure_schema('a', $structure),
            ['id' => 1, 'note' => 'x', 'tag' => 'y'],
            ['id' => 1, 'note' => 'x', 'tag' => 'y'],
        ];
        yield 'structure: an optional nullable element given null reads back absent' => [
            structure_schema('a', $structure),
            ['id' => 1, 'note' => null, 'tag' => null],
            ['id' => 1, 'tag' => null],
        ];
        yield 'structure: an absent optional element stays absent' => [
            structure_schema('a', $structure),
            ['id' => 1, 'tag' => 'y'],
            ['id' => 1, 'tag' => 'y'],
        ];
    }

    /**
     * @return Generator<string, array{Definition<mixed>}>
     */
    public static function not_null_definitions(): Generator
    {
        foreach (self::definitions() as $name => [$definition]) {
            yield $name => [$definition];
        }
    }

    /**
     * @return Generator<string, array{Definition<mixed>, string}>
     */
    public static function refusals(): Generator
    {
        yield 'a definition outside the nineteen' => [
            new ForeignTypeDefinition('a', type_integer()),
            'Row does not match its schema: column "a": integer cannot be a batch column, only the 19 Flow definitions have a column kind',
        ];
        yield 'a mixed element' => [
            list_schema('a', type_list(type_mixed())),
            'Row does not match its schema: column "a": list<mixed> cannot be a batch column, a mixed element has no column kind, declare it or use json',
        ];
        yield 'a wildcard enum' => [
            enum_schema('a', UnitEnum::class),
            'Row does not match its schema: column "a": enum<UnitEnum> cannot be a batch column, declare the concrete enum class',
        ];
        yield 'a type without a column kind' => [
            list_schema('a', type_list(type_instance_of(stdClass::class))),
            'Row does not match its schema: column "a": list<object<stdClass>> cannot be a batch column, type object<stdClass> has no column kind',
        ];
    }

    /**
     * @return Generator<string, array{Definition<mixed>, mixed, bool}>
     */
    public static function temporal_range(): Generator
    {
        yield 'datetime at the upper bound' => [
            datetime_schema('a'),
            new DateTimeImmutable('@9223372036854.775807'),
            true,
        ];
        yield 'datetime past the upper bound' => [
            datetime_schema('a'),
            new DateTimeImmutable('@9223372036854.775808'),
            false,
        ];
        yield 'datetime at the lower bound' => [datetime_schema('a'), new DateTimeImmutable('@-9223372036854'), true];
        yield 'datetime past the lower bound' => [
            datetime_schema('a'),
            new DateTimeImmutable('@-9223372036855'),
            false,
        ];
        yield 'date at the upper bound' => [
            date_schema('a'),
            new DateTimeImmutable('@' . ((2 ** 31 - 1) * 86_400)),
            true,
        ];
        yield 'date past the upper bound' => [
            date_schema('a'),
            new DateTimeImmutable('@' . ((2 ** 31) * 86_400)),
            false,
        ];
        yield 'date at the lower bound' => [date_schema('a'), new DateTimeImmutable('@' . (-2 ** 31 * 86_400)), true];
        yield 'date past the lower bound' => [
            date_schema('a'),
            new DateTimeImmutable('@' . ((-2 ** 31 - 1) * 86_400)),
            false,
        ];
        yield 'time at the upper bound' => [
            time_schema('a'),
            DateIntervalMother::seconds(9_223_372_036_854, 0.775807, 0),
            true,
        ];
        yield 'time past the upper bound' => [
            time_schema('a'),
            DateIntervalMother::seconds(9_223_372_036_854, 0.775808, 0),
            false,
        ];
        yield 'negative time at the bound' => [
            time_schema('a'),
            DateIntervalMother::seconds(9_223_372_036_854, 0.775807, 1),
            true,
        ];
        yield 'negative time past the bound' => [
            time_schema('a'),
            DateIntervalMother::seconds(9_223_372_036_854, 0.775808, 1),
            false,
        ];
        yield 'time with a negative component past the bound' => [
            time_schema('a'),
            DateInterval::createFromDateString('-9223372036860 seconds'),
            false,
        ];
    }

    /**
     * @param Definition<mixed> $definition
     */
    #[DataProvider('definitions')]
    public function test_round_trips(Definition $definition, mixed $value, mixed $expected): void
    {
        static::assertEquals($expected, ColumnMother::of($definition, [$value])->value(0));
        static::assertEquals([$expected], ColumnMother::of($definition, [$value])->values());
    }

    /**
     * @param Definition<mixed> $definition
     */
    #[DataProvider('definitions')]
    public function test_round_trips_null_under_a_nullable_definition(
        Definition $definition,
        mixed $value,
        mixed $expected,
    ): void {
        $column = ColumnMother::of($definition->makeNullable(), [$value, null]);

        static::assertEquals([$expected, null], $column->values());
        static::assertSame(1, $column->nullCount());
        static::assertTrue($column->isNull(1));
        static::assertFalse($column->isNull(0));
    }

    /**
     * @param Definition<mixed> $definition
     */
    #[DataProvider('not_null_definitions')]
    public function test_refuses_null_under_a_not_null_definition(Definition $definition): void
    {
        $this->expectException(ColumnMismatchException::class);
        $this->expectExceptionMessageIsOrContains('could not convert null to');

        new PhpBackend()
            ->builder($definition)
            ->append(null);
    }

    #[TestWith([HashAlgorithm::md5, '098f6bcd4621d373cade4e832627b4f6', 'd41d8cd98f00b204e9800998ecf8427e'])]
    #[TestWith([
        HashAlgorithm::sha256,
        '9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08',
        'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
    ])]
    #[TestWith([HashAlgorithm::xxh128, '6c78e0e3bd51d358d01e758642b85fb8', '99aa06d3014798d86001c324468d497f'])]
    public function test_hash_gives_the_full_hex_digest_and_keeps_nulls(
        HashAlgorithm $algorithm,
        string $test,
        string $empty,
    ): void {
        static::assertSame(
            [$test, null, $empty],
            new PhpBackend()
                ->hash(ColumnMother::of(str_schema('value', nullable: true), ['test', null, '']), $algorithm)
                ->physicals(),
        );
    }

    public function test_html_round_trips(): void
    {
        $document = type_instance_of(HTMLDocument::class)->assert(ColumnMother::of(
            html_schema('a'),
            ['<!DOCTYPE html><html><head></head><body><p>a</p></body></html>'],
        )->value(0));
        $element = type_instance_of(HTMLElement::class)->assert(ColumnMother::of(html_element_schema('a'), [
            type_html_element()->cast('<p>a</p>'),
        ])->value(0));

        static::assertStringContainsString(
            '<p>a</p>',
            type_string()->assert(new HtmlDocumentPhysical()->toPhysical($document)),
        );
        static::assertSame(
            '<p>a</p>',
            new HtmlElementPhysical()->markup(type_string()->assert(new HtmlElementPhysical()->toPhysical($element))),
        );
    }

    public function test_the_null_definition_holds_nulls_only(): void
    {
        $column = ColumnMother::of(null_schema('a'), [null, null, null]);

        static::assertSame(3, $column->count());
        static::assertSame(3, $column->nullCount());
        static::assertSame([null, null, null], $column->values());
    }

    /**
     * @param Definition<mixed> $definition
     */
    #[DataProvider('refusals')]
    public function test_refuses(Definition $definition, string $message): void
    {
        $this->expectException(ColumnMismatchException::class);
        $this->expectExceptionMessageIsOrContains($message);

        new PhpBackend()->builder($definition);
    }

    public function test_time_refuses_months(): void
    {
        $this->expectException(ColumnMismatchException::class);
        $this->expectExceptionMessageIsOrContains(
            "Relative DateInterval (with months/years) can't be stored in a time column",
        );

        new PhpBackend()
            ->builder(time_schema('a'))
            ->append('P1M');
    }

    /**
     * @param Definition<mixed> $definition
     */
    #[DataProvider('temporal_range')]
    public function test_temporal_range(Definition $definition, mixed $value, bool $accepted): void
    {
        if (!$accepted) {
            $this->expectException(SchemaMismatchException::class);
            $this->expectExceptionMessageIsOrContains('outside the');
        }

        static::assertIsInt(ColumnMother::of($definition, [$value])->at(0));
    }

    public function test_date_reads_back_in_utc(): void
    {
        $date = type_instance_of(DateTimeImmutable::class)->assert(ColumnMother::of(date_schema('a'), [
            new DateTimeImmutable('2024-03-05 00:30:00', new DateTimeZone('Asia/Tokyo')),
        ])->value(0));

        static::assertInstanceOf(DateTimeImmutable::class, $date);
        static::assertSame('UTC', $date->getTimezone()->getName());
        static::assertSame('2024-03-05 00:00:00', $date->format('Y-m-d H:i:s'));
    }

    public function test_datetime_reads_back_in_the_column_zone(): void
    {
        $datetime = type_instance_of(DateTimeImmutable::class)->assert(ColumnMother::of(
            datetime_schema('a', zone: 'Europe/Warsaw'),
            [
                new DateTimeImmutable('2024-01-02 03:04:05 UTC'),
            ],
        )->value(0));

        static::assertInstanceOf(DateTimeImmutable::class, $datetime);
        static::assertSame('Europe/Warsaw', $datetime->getTimezone()->getName());
    }

    public function test_time_reads_back_with_days_folded_and_no_days_count(): void
    {
        $time = type_instance_of(DateInterval::class)->assert(ColumnMother::of(time_schema('a'), [new DateInterval(
            'P2DT1H',
        )])->value(0));

        static::assertInstanceOf(DateInterval::class, $time);
        static::assertSame(0, $time->d);
        static::assertSame(49, $time->h);
        static::assertFalse($time->days);
    }

    public function test_constant_holds_one_value(): void
    {
        $column = new PhpBackend()->constant(int_schema('a'), '7', 3);

        static::assertSame(3, $column->count());
        static::assertSame(0, $column->nullCount());
        static::assertSame([7, 7, 7], $column->values());
        static::assertSame(7, $column->value(2));
        static::assertSame(7, $column->at(1));
    }

    public function test_constant_null(): void
    {
        $column = new PhpBackend()->constant(int_schema('a', nullable: true), null, 2);

        static::assertSame(2, $column->nullCount());
        static::assertSame([null, null], $column->values());
        static::assertTrue($column->isNull(0));
    }

    public function test_constant_refuses_null_under_a_not_null_definition(): void
    {
        $this->expectException(ColumnMismatchException::class);
        $this->expectExceptionMessageIsOrContains(
            'column "a": could not convert null to integer, column is not nullable',
        );

        new PhpBackend()->constant(int_schema('a'), null, 2);
    }

    public function test_constant_null_under_the_null_definition(): void
    {
        static::assertSame(
            2,
            new PhpBackend()
                ->constant(null_schema('a'), null, 2)
                ->nullCount(),
        );
    }

    public function test_constant_slice_take_and_concat(): void
    {
        $backend = new PhpBackend();
        $column = $backend->constant(int_schema('a'), 7, 5);

        static::assertSame([7, 7], $column->slice(1, 2)->values());
        static::assertSame([7, 7, 7], $column->take([0, 4, 2])->values());
        static::assertSame([7, 7, 7, 7, 7, 7], $column->concat($backend->constant(int_schema('a'), 7, 1))->values());
        static::assertSame([7, 7, 7, 7, 7, 8], $column->concat($backend->constant(int_schema('a'), 8, 1))->values());
    }

    /**
     * @param Definition<mixed> $definition
     */
    #[DataProvider('definitions')]
    public function test_decode_round_trips(Definition $definition, mixed $value, mixed $expected): void
    {
        $nullable = $definition->makeNullable();
        $column = ColumnMother::of($nullable, [$value, null, $value]);
        $backend = new PhpBackend();

        foreach ([$column, $column->slice(1, 2), $column->take([2, 1])] as $variant) {
            static::assertEquals(
                $variant->values(),
                $backend->decode($nullable, $variant->encode(), $variant->count(), $variant->nullCount())->values(),
            );
        }
    }

    public function test_an_integer_key_of_a_string_map_is_encoded_as_its_text(): void
    {
        $definition = map_schema('m', type_map(type_string(), type_optional(type_string())));

        static::assertSame(
            [[1 => 'x', 'b' => 'y'], [-1 => null]],
            new PhpBackend()
                ->decode(
                    $definition,
                    ColumnMother::of($definition, [[1 => 'x', 'b' => 'y'], [-1 => null]])->encode(),
                    2,
                    0,
                )
                ->values(),
        );
    }

    public function test_decode_round_trips_a_null_column(): void
    {
        static::assertSame(
            [null, null],
            new PhpBackend()
                ->decode(null_schema('a'), ColumnMother::of(null_schema('a'), [null, null])->encode(), 2, 2)
                ->values(),
        );
    }

    /**
     * @return Generator<string, array{Definition<mixed>, list<string>, int, int, string}>
     */
    public static function corrupt_buffers(): Generator
    {
        yield 'too few buffers' => [int_schema('a'), [''], 1, 0, 'Column buffers exhausted'];
        yield 'short fixed buffer' => [
            int_schema('a'),
            ['', "\x01\x00"],
            1,
            0,
            'Int64 values buffer of 2 bytes, expected 8 for 1 rows',
        ];
        yield 'offsets not from 0' => [
            str_schema('a'),
            ['', "\x01\x00\x00\x00\x02\x00\x00\x00", 'ab'],
            1,
            0,
            'Utf8 offsets start at 1, not 0',
        ];
        yield 'offsets not monotonic' => [
            str_schema('a'),
            ['', "\x00\x00\x00\x00\x02\x00\x00\x00\x01\x00\x00\x00", 'ab'],
            2,
            0,
            'Utf8 offsets are not monotonic',
        ];
        yield 'offsets past the data' => [
            str_schema('a'),
            ['', "\x00\x00\x00\x00\x03\x00\x00\x00", 'ab'],
            1,
            0,
            'Utf8 data buffer of 2 bytes, the last offset is 3',
        ];
        yield 'map entries validity present' => [
            map_schema('a', type_map(type_string(), type_integer())),
            ['', "\x00\x00\x00\x00\x00\x00\x00\x00", "\x01", '', "\x00\x00\x00\x00", '', '', ''],
            1,
            0,
            'Map entries validity must be omitted, got 1 bytes',
        ];
        yield 'null count disagreeing with the bitmap' => [
            int_schema('a', nullable: true),
            ["\x01", "\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"],
            2,
            0,
            'Column null count 0 disagrees with its validity bitmap (1 nulls in 2 rows)',
        ];
        yield 'short validity bitmap' => [
            int_schema('a', nullable: true),
            ['', ''],
            9,
            0,
            'Int64 values buffer of 0 bytes, expected 72 for 9 rows',
        ];
        yield 'null column with a wrong null count' => [
            null_schema('a'),
            [],
            2,
            1,
            'Null column of 2 rows carries a null count of 1',
        ];
        yield 'leftover buffers' => [
            int_schema('a'),
            ['', "\x01\x00\x00\x00\x00\x00\x00\x00", ''],
            1,
            0,
            'Column "a": 1 buffers left after decoding',
        ];
    }

    /**
     * @param Definition<mixed> $definition
     * @param list<string> $buffers
     */
    #[DataProvider('corrupt_buffers')]
    public function test_decode_refuses(
        Definition $definition,
        array $buffers,
        int $count,
        int $nullCount,
        string $message,
    ): void {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains($message);

        new PhpBackend()->decode($definition, $buffers, $count, $nullCount);
    }

    public function test_adopt_returns_its_own_column(): void
    {
        $column = ColumnMother::of(int_schema('a'), [1, 2]);

        static::assertSame($column, new PhpBackend()->adopt(int_schema('a'), $column));
    }

    /**
     * @return Generator<string, array{Definition<mixed>, Column}>
     */
    public static function own_nested_and_constant_columns(): Generator
    {
        yield 'constant' => [int_schema('v'), new PhpBackend()->constant(int_schema('v'), 1, 2)];
        yield 'list' => [
            list_schema('v', type_list(type_integer())),
            array_to_rows(
                [['v' => [1]]],
                schema(list_schema('v', type_list(type_integer()))),
                new PhpBackend(),
            )->column('v'),
        ];
        yield 'map' => [
            map_schema('v', type_map(type_string(), type_integer())),
            array_to_rows(
                [['v' => [
                    'a' => 1,
                ]]],
                schema(map_schema('v', type_map(type_string(), type_integer()))),
                new PhpBackend(),
            )->column('v'),
        ];
        yield 'structure' => [
            structure_schema('v', type_structure(['a' => type_integer()])),
            array_to_rows(
                [['v' => [
                    'a' => 1,
                ]]],
                schema(structure_schema('v', type_structure(['a' => type_integer()]))),
                new PhpBackend(),
            )->column('v'),
        ];
    }

    /**
     * @param Definition<mixed> $definition
     */
    #[DataProvider('own_nested_and_constant_columns')]
    public function test_adopt_returns_its_own_nested_or_constant_column(Definition $definition, Column $column): void
    {
        static::assertSame($column, new PhpBackend()->adopt($definition, $column));
    }

    public function test_adopt_copies_a_foreign_column(): void
    {
        $foreign = new ForeignColumnStub(ColumnMother::of(str_schema('a', nullable: true), ['x', null, 'z']));

        $adopted = new PhpBackend()->adopt(str_schema('a', nullable: true), $foreign);

        static::assertNotSame($foreign, $adopted);
        static::assertSame(['x', null, 'z'], $adopted->values());
        static::assertSame(1, $adopted->nullCount());
    }

    public function test_adopt_copies_an_empty_foreign_column(): void
    {
        $foreign = new ForeignColumnStub(ColumnMother::of(int_schema('a'), []));

        $adopted = new PhpBackend()->adopt(int_schema('a'), $foreign);

        static::assertNotSame($foreign, $adopted);
        static::assertSame(0, $adopted->count());
    }

    public function test_adopt_refuses_a_null_under_not_null(): void
    {
        $foreign = new ForeignColumnStub(ColumnMother::of(int_schema('a', nullable: true), [1, null]));

        $this->expectException(ColumnMismatchException::class);
        $this->expectExceptionMessageIsOrContains(
            ColumnMismatchException::valueDoesNotMatch('a', 'integer', null)->getMessage(),
        );

        new PhpBackend()->adopt(int_schema('a'), $foreign);
    }

    public function test_adopt_refuses_an_untyped_column(): void
    {
        $this->expectException(ColumnMismatchException::class);
        $this->expectExceptionMessageIsOrContains(
            'column "a": mixed cannot be a batch column, an untyped function result exists only inside function evaluation',
        );

        new PhpBackend()->adopt(int_schema('a'), new ValueColumn([1, 2]));
    }

    public function test_allocated_bytes_is_zero(): void
    {
        static::assertSame(0, new PhpBackend()->allocatedBytes());
    }

    public function test_allocated_peak_bytes_is_zero(): void
    {
        static::assertSame(0, new PhpBackend()->allocatedPeakBytes());
    }

    public function test_modulo_and_row_hashes_have_no_nulls(): void
    {
        $backend = new PhpBackend();
        $required = ColumnMother::of(int_schema('a'), [5]);

        static::assertSame([0, 0], [
            $backend->modulo($required, ColumnMother::of(int_schema('b'), [3]))->nullCount(),
            $backend->rowHashes(['a' => $required], 1)->nullCount(),
        ]);
    }

    public function test_add_of_an_integer_and_a_float_is_no_overflow(): void
    {
        static::assertSame(
            [2.5],
            new PhpBackend()->add(
                ColumnMother::of(int_schema('a'), [1]),
                ColumnMother::of(float_schema('b'), [1.5]),
            )->values(),
        );
    }

    public function test_sort_working_bytes_add_up_every_column(): void
    {
        static::assertSame(88, new PhpBackend()->sortWorkingBytes(
            array_to_rows([['a' => 1, 'b' => null]], schema(int_schema('a'), int_schema('b', true))),
            [],
        ));
    }

    public function test_release_freed_memory_changes_nothing(): void
    {
        $backend = new PhpBackend();

        static::assertSame(0, $backend->allocatedBytes());

        $backend->releaseFreedMemory();

        static::assertSame(0, $backend->allocatedBytes());
    }

    /**
     * @return Generator<string, array{Schema, Closure(int): array<string, mixed>, list<string>}>
     */
    public static function sort_shapes(): Generator
    {
        $padding = str_schema('pad');
        $pad = static fn(int $id): string => 'pad-' . ($id % 13);

        yield 'an int key' => [
            schema(int_schema('id')),
            static fn(int $id): array => ['id' => ($id * 7919) % 4097],
            ['id'],
        ];
        yield 'two keys over strings' => [
            schema(int_schema('id'), str_schema('k'), $padding),
            static fn(int $id): array => ['id' => $id, 'k' => 'k' . ($id % 97), 'pad' => $pad($id)],
            ['k', 'id'],
        ];
        yield 'a nullable key on the rank path' => [
            schema(int_schema('id', nullable: true)),
            static fn(int $id): array => ['id' => ($id % 4) === 0 ? null : ($id * 7919) % 4097],
            ['id'],
        ];
        yield 'a list column' => [
            schema(int_schema('id'), list_schema('list', type_list(type_integer()))),
            static fn(int $id): array => ['id' => ($id * 7919) % 4097, 'list' => [$id % 97, 2, 3, 4, 5, 6, 7, 8]],
            ['id'],
        ];
        yield 'a map column' => [
            schema(int_schema('id'), map_schema('map', type_map(type_string(), type_integer()))),
            static fn(int $id): array => ['id' => ($id * 7919) % 4097, 'map' => ['k' . ($id % 5) => $id, 'q' => 1]],
            ['id'],
        ];
        yield 'a struct column' => [
            schema(
                int_schema('id'),
                structure_schema('struct', type_structure(['a' => type_integer(), 'b' => type_string()])),
            ),
            static fn(int $id): array => ['id' => ($id * 7919) % 4097, 'struct' => ['a' => $id % 97, 'b' => $pad($id)]],
            ['id'],
        ];
        yield 'a list key' => [
            schema(list_schema('list', type_list(type_integer())), $padding),
            static fn(int $id): array => ['list' => [($id * 7919) % 4097, $id], 'pad' => $pad($id)],
            ['list'],
        ];
        yield 'a 21-int list key' => [
            schema(list_schema('list', type_list(type_integer()))),
            static fn(int $id): array => ['list' => range($id % 50, ($id % 50) + 20)],
            ['list'],
        ];
        yield 'a struct key' => [
            schema(
                structure_schema('struct', type_structure(['a' => type_integer(), 'b' => type_string()])),
                int_schema('id'),
            ),
            static fn(int $id): array => ['struct' => ['a' => ($id * 7919) % 4097, 'b' => $pad($id)], 'id' => $id],
            ['struct'],
        ];
        yield 'a map key' => [
            schema(map_schema('map', type_map(type_string(), type_integer())), int_schema('id')),
            static fn(int $id): array => ['map' => ['k' . ($id % 5) => $id, 'q' => 1], 'id' => $id],
            ['map'],
        ];
    }

    /**
     * @param Closure(int): array<string, mixed> $row
     * @param list<string> $keys
     */
    #[DataProvider('sort_shapes')]
    public function test_sort_working_bytes_cover_the_heap_the_sort_allocates(
        Schema $schema,
        Closure $row,
        array $keys,
    ): void {
        $backend = new PhpBackend();
        // one row past a power of two: every array the sort builds has grown to twice what it holds
        $rows = array_to_rows(array_map($row, range(1, 4097)), $schema, $backend);
        $columns = array_map(static fn(string $key): SortColumn => new SortColumn($key), $keys);

        memory_reset_peak_usage();
        $before = memory_get_usage();
        $sorted = $backend->sort($rows, $columns);
        $allocated = memory_get_peak_usage() - $before;

        static::assertCount(4097, $sorted);
        static::assertGreaterThanOrEqual($allocated, $backend->sortWorkingBytes($rows, $columns));
        static::assertLessThan(3 * $allocated, $backend->sortWorkingBytes($rows, $columns));
    }

    /**
     * @param Closure(int): array<string, mixed> $row
     * @param list<string> $keys
     */
    #[DataProvider('sort_shapes')]
    public function test_gathered_bytes_cover_what_a_copy_of_each_column_allocates(
        Schema $schema,
        Closure $row,
        array $keys,
    ): void {
        $backend = new PhpBackend();
        $rows = array_to_rows(array_map($row, range(1, 4097)), $schema, $backend);
        $order = range(4096, 0, -1);

        foreach ($rows->columns() as $name => $column) {
            memory_reset_peak_usage();
            $before = memory_get_usage();
            $copy = $column->take($order);
            $allocated = memory_get_peak_usage() - $before;

            static::assertSame(4097, $copy->count());
            static::assertGreaterThanOrEqual($allocated, $backend->gatheredBytes($column), (string) $name);
            static::assertLessThan(3 * $allocated, $backend->gatheredBytes($column), (string) $name);
        }
    }

    /**
     * @return Generator<string, array{Schema, list<array<string, mixed>>, int, int}>
     */
    public static function estimated_bytes(): Generator
    {
        yield 'integers' => [schema(int_schema('v')), [['v' => 1], ['v' => 2]], 80, 448];
        yield 'integers with a null' => [schema(int_schema('v', true)), [['v' => 1], ['v' => null]], 96, 640];
        yield 'floats' => [schema(float_schema('v')), [['v' => 1.5], ['v' => 2.5]], 80, 640];
        yield 'strings' => [schema(str_schema('v')), [['v' => 'a'], ['v' => 'b']], 80, 448];
        yield 'strings with a null' => [schema(str_schema('v', true)), [['v' => 'a'], ['v' => null]], 96, 640];
        yield 'time zones' => [
            schema(time_zone_schema('v')),
            [['v' => new DateTimeZone('UTC')], ['v' => new DateTimeZone('UTC')]],
            80,
            1536,
        ];
        yield 'list of lists' => [
            schema(list_schema('v', type_list(type_list(type_integer())))),
            [['v' => [[1], [2, 3]]], ['v' => [[4]]]],
            736,
            2784,
        ];
        yield 'list of maps' => [
            schema(list_schema('v', type_list(type_map(type_string(), type_integer())))),
            [['v' => [['a' => 1]]], ['v' => [['b' => 2, 'c' => 3]]]],
            672,
            2816,
        ];
        yield 'map of lists' => [
            schema(map_schema('v', type_map(type_string(), type_list(type_integer())))),
            [['v' => ['a' => [1]]], ['v' => ['b' => [2, 3], 'c' => [4]]]],
            856,
            3392,
        ];
        yield 'structure with a list' => [
            schema(structure_schema('v', type_structure([
                'a' => type_integer(),
                'b' => type_list(type_integer()),
            ]))),
            [['v' => ['a' => 1, 'b' => [1]]], ['v' => ['a' => 2, 'b' => [2, 3]]]],
            472,
            2912,
        ];
    }

    /**
     * @param list<array<string, mixed>> $data
     */
    #[DataProvider('estimated_bytes')]
    public function test_gathered_and_ordered_bytes_follow_the_per_slot_estimate(
        Schema $schema,
        array $data,
        int $gathered,
        int $ordered,
    ): void {
        $column = array_to_rows($data, $schema, new PhpBackend())->column('v');

        static::assertSame($gathered, new PhpBackend()->gatheredBytes($column));
        static::assertSame($ordered, new PhpBackend()->orderedBytes($column));
    }

    public function test_gathered_bytes_of_a_constant_column_are_none(): void
    {
        static::assertSame(0, new PhpBackend()->gatheredBytes(new PhpBackend()->constant(int_schema('id'), 1, 4097)));
    }

    /**
     * @param Closure(int): array<string, mixed> $row
     * @param list<string> $keys
     */
    #[DataProvider('sort_shapes')]
    public function test_ordered_bytes_cover_what_a_sort_key_allocates(Schema $schema, Closure $row, array $keys): void
    {
        $backend = new PhpBackend();
        $rows = array_to_rows(array_map($row, range(1, 4097)), $schema, $backend);

        foreach ($keys as $key) {
            $order = new RowOrder([new SortColumn($key)]);

            memory_reset_peak_usage();
            $before = memory_get_usage();
            $permutation = $order->permutation($order->keys($rows), 4097);
            $allocated = memory_get_peak_usage() - $before;

            static::assertCount(4097, $permutation);
            static::assertGreaterThanOrEqual($allocated, $backend->orderedBytes($rows->column($key)), $key);
            static::assertLessThan(3 * $allocated, $backend->orderedBytes($rows->column($key)), $key);
        }
    }

    /**
     * @return Generator<string, array{Rows, Codec}>
     */
    public static function frame_round_trips(): Generator
    {
        $cases = [
            'all column types' => RowsMother::withAllColumnTypes(),
            'worked example' => RowsMother::workedExample(),
            'list with a null slot' => array_to_rows([
                ['l' => [1, 2]],
                ['l' => null],
                ['l' => []],
            ], schema(list_schema('l', type_list(type_integer()), nullable: true))),
            'map' => array_to_rows([
                ['m' => ['a' => 1]],
                ['m' => ['b' => 2, 'c' => 3]],
            ], schema(map_schema('m', type_map(type_string(), type_integer())))),
            'structure with a null parent' => array_to_rows([
                ['s' => ['a' => 1]],
                ['s' => null],
            ], schema(structure_schema('s', type_structure(['a' => type_integer()]), nullable: true))),
            'null column' => array_to_rows([['n' => null], ['n' => null]], schema(null_schema('n'))),
            'list of nulls' => array_to_rows([
                ['l' => [null, null]],
                ['l' => [null]],
            ], schema(list_schema('l', type_list(type_null())))),
            'map of null values' => array_to_rows([['m' => [
                'a' => null,
            ]]], schema(map_schema('m', type_map(type_string(), type_null())))),
            'no columns' => array_to_rows([[], [], []], schema()),
        ];

        foreach ($cases as $name => $rows) {
            yield $name . ' / noop' => [$rows, new NoopCodec()];
            yield $name . ' / trailing zeros' => [$rows, new TrailingZerosCodecStub()];
            yield $name . ' / prefixing' => [$rows, new PrefixingCodecStub()];
        }
    }

    #[DataProvider('frame_round_trips')]
    public function test_decode_frame_round_trips(Rows $rows, Codec $codec): void
    {
        $decoded = new PhpBackend()->decodeFrame(new PhpBackend()->encodeFrame($rows, $codec), $rows->schema(), $codec);

        static::assertSame($rows->count(), $decoded->count());
        static::assertEquals($rows->toArray(), $decoded->toArray());
    }

    public function test_decode_frame_of_a_numeric_column_name_round_trips(): void
    {
        $rows = array_to_rows([['0' => 1], ['0' => null]], schema(int_schema('0', nullable: true)));

        static::assertSame(
            $rows->toArray(),
            new PhpBackend()
                ->decodeFrame(new PhpBackend()->encodeFrame($rows, new NoopCodec()), $rows->schema(), new NoopCodec())
                ->toArray(),
        );
    }

    public function test_decode_frame_accepts_a_null_struct_child_under_a_null_parent(): void
    {
        $rows = array_to_rows([
            ['s' => ['a' => 1, 'b' => 'x']],
            ['s' => null],
        ], schema(structure_schema('s', type_structure(['a' => type_integer(), 'b' => type_string()]), nullable: true)));

        static::assertSame(
            $rows->toArray(),
            new PhpBackend()
                ->decodeFrame(new PhpBackend()->encodeFrame($rows, new NoopCodec()), $rows->schema(), new NoopCodec())
                ->toArray(),
        );
    }

    /**
     * @return Generator<string, array{string, string}>
     */
    public static function frame_refusals(): Generator
    {
        $body = new PhpBackend()->encodeFrame(RowsMother::workedExample(), new NoopCodec());

        yield 'a body shorter than the directory counts' => [
            substr($body, 0, 11),
            'Floe BATCH frame is truncated, its directory is incomplete',
        ];
        yield 'a directory cut short' => [
            substr($body, 0, 40),
            'Floe BATCH frame is truncated, its directory is incomplete',
        ];
        yield 'a node count other than the schema' => [
            FrameContext::patch($body, [1 => 3]),
            'Floe BATCH frame holds 3 nodes, the schema describes 2',
        ];
        yield 'a buffer count other than the schema' => [
            FrameContext::patch($body, [2 => 4]),
            'Floe BATCH frame holds 4 buffers, the schema describes 5',
        ];
        yield 'a column of another row count' => [
            FrameContext::patch($body, [3 => 3]),
            'Floe BATCH frame column "id" holds 3 rows, the frame 2',
        ];
        yield 'more nulls than rows' => [
            FrameContext::patch($body, [4 => 3]),
            'Floe BATCH frame column "id" has 3 nulls in 2 rows',
        ];
        yield 'a buffer past the area' => [
            FrameContext::patch($body, [10 => 200]),
            'Floe BATCH frame buffer 1 lies outside the 80-byte buffer area',
        ];
        yield 'a buffer shorter than its prefix' => [
            FrameContext::patch($body, [10 => 4]),
            'Floe BATCH frame buffer 1 is shorter than its 8-byte length prefix',
        ];
        yield 'a null count other than the bitmap' => [
            FrameContext::patch($body, [6 => 0]),
            'Floe BATCH frame column "name" is malformed: Column null count 0 disagrees with its validity bitmap (1 nulls in 2 rows)',
        ];
    }

    #[DataProvider('frame_refusals')]
    public function test_decode_frame_refuses(string $body, string $message): void
    {
        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains($message);

        new PhpBackend()->decodeFrame($body, RowsMother::workedExample()->schema(), new NoopCodec());
    }

    public function test_decode_frame_refuses_a_buffer_that_decodes_to_another_length_than_its_prefix(): void
    {
        $body = new PhpBackend()->encodeFrame(RowsMother::workedExample(), new TrailingZerosCodecStub());

        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Floe BATCH frame buffer 1 decodes to 16 bytes, its prefix declares 15',
        );

        new PhpBackend()->decodeFrame(
            substr_replace($body, pack('P', 15), 72, 8),
            RowsMother::workedExample()->schema(),
            new TrailingZerosCodecStub(),
        );
    }

    public function test_decode_frame_refuses_child_nodes_that_disagree_with_the_buffers(): void
    {
        $rows = array_to_rows([
            ['l' => [1, 2]],
            ['l' => null],
        ], schema(list_schema('l', type_list(type_integer()), nullable: true)));

        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Floe BATCH frame column "l" declares nodes that disagree with its buffers',
        );

        new PhpBackend()->decodeFrame(FrameContext::patch(new PhpBackend()->encodeFrame($rows, new NoopCodec()), [
            5 => 3,
        ]), $rows->schema(), new NoopCodec());
    }

    public function test_decode_frame_refuses_a_column_refusal_as_malformed(): void
    {
        $body = FrameContext::patch(new PhpBackend()->encodeFrame(RowsMother::workedExample(), new NoopCodec()), [
            10 => 10,
        ]);

        try {
            new PhpBackend()->decodeFrame($body, RowsMother::workedExample()->schema(), new NoopCodec());
            static::fail('A cut values buffer must be refused');
        } catch (FloeException $e) {
            static::assertSame(
                'Floe BATCH frame column "id" is malformed: Int64 values buffer of 2 bytes, expected 16 for 2 rows',
                $e->getMessage(),
            );
            static::assertInstanceOf(InvalidArgumentException::class, $e->getPrevious());
        }
    }

    public function test_decode_frame_refuses_a_not_null_column_with_a_null_node(): void
    {
        $body = new PhpBackend()->encodeFrame(array_to_rows([
            ['id' => 1],
            ['id' => null],
        ], schema(int_schema('id', nullable: true))), new NoopCodec());

        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Floe BATCH frame is malformed: Rows do not match their schema: column "id" (row 1): could not convert null to integer, column is not nullable',
        );

        new PhpBackend()->decodeFrame($body, schema(int_schema('id')), new NoopCodec());
    }

    public function test_decode_frame_refuses_a_null_in_a_non_optional_list_element(): void
    {
        $body = new PhpBackend()->encodeFrame(array_to_rows([['l' => [
            1,
            null,
        ]]], schema(list_schema('l', type_list(type_optional(type_integer()))))), new NoopCodec());

        try {
            new PhpBackend()->decodeFrame($body, schema(list_schema('l', type_list(type_integer()))), new NoopCodec());
            static::fail('A null list element must be refused');
        } catch (FloeException $e) {
            static::assertSame(
                'Floe BATCH frame column "l" is malformed: List child holds 1 nulls in a non-nullable integer',
                $e->getMessage(),
            );
            static::assertInstanceOf(InvalidArgumentException::class, $e->getPrevious());
        }
    }

    public function test_decode_frame_refuses_a_null_map_key(): void
    {
        $rows = array_to_rows([['m' => [
            1 => null,
        ]]], schema(map_schema('m', type_map(type_integer(), type_optional(type_integer())))));
        $words = FrameContext::directory(new PhpBackend()->encodeFrame($rows, new NoopCodec()));
        $body = FrameContext::patch(new PhpBackend()->encodeFrame($rows, new NoopCodec()), [
            8 => 1,
            10 => 0,
            17 => $words[21],
            18 => $words[22],
            21 => $words[17],
            22 => $words[18],
        ]);

        try {
            new PhpBackend()->decodeFrame($body, $rows->schema(), new NoopCodec());
            static::fail('A null map key must be refused');
        } catch (FloeException $e) {
            static::assertSame(
                'Floe BATCH frame column "m" is malformed: Map key child holds 1 nulls in a non-nullable integer',
                $e->getMessage(),
            );
            static::assertInstanceOf(InvalidArgumentException::class, $e->getPrevious());
        }
    }

    public function test_encode_frame_of_the_worked_example(): void
    {
        static::assertSame(
            '020000000200000005000000020000000000000002000000010000000000000000000000000000001800000018000000090000002800000014000000400000000a00000000000000ffffffffffffffff01000000000000000200000000000000ffffffffffffffff0100000000000000ffffffffffffffff00000000020000000200000000000000ffffffffffffffff6162000000000000',
            bin2hex(new PhpBackend()->encodeFrame(RowsMother::workedExample(), new NoopCodec())),
        );
    }

    public function test_encode_frame_wraps_each_buffer_behind_its_length_with_a_codec(): void
    {
        static::assertSame(
            '020000000200000005000000020000000000000002000000010000000000000000000000000000001200000018000000090000002800000012000000400000000a00000000000000100000000000000001000000000000000207000000000000ffffffffffffffff01000000000000000c0000000000000000000000020000000203000000000000ffffffffffffffff6162000000000000',
            bin2hex(new PhpBackend()->encodeFrame(RowsMother::workedExample(), new TrailingZerosCodecStub())),
        );
    }

    public function test_encode_frame_stores_raw_when_the_codec_output_is_not_smaller(): void
    {
        static::assertSame(
            new PhpBackend()->encodeFrame(RowsMother::workedExample(), new NoopCodec()),
            new PhpBackend()->encodeFrame(RowsMother::workedExample(), new PrefixingCodecStub()),
        );
    }

    public function test_encode_frame_of_a_list_with_a_null_slot(): void
    {
        static::assertSame(
            [2, 2, 4, 2, 1, 2, 0, 0, 9, 16, 20, 0, 0, 40, 24],
            FrameContext::directory(new PhpBackend()->encodeFrame(array_to_rows([
                ['l' => [1, 2]],
                ['l' => null],
            ], schema(list_schema('l', type_list(type_integer()), nullable: true))), new NoopCodec())),
        );
    }

    public function test_encode_frame_of_a_map_entries_node_and_extent(): void
    {
        static::assertSame(
            [2, 4, 8, 2, 0, 3, 0, 3, 0, 3, 0, 0, 0, 0, 20, 0, 0, 0, 0, 24, 24, 48, 11, 0, 0, 64, 32],
            FrameContext::directory(new PhpBackend()->encodeFrame(array_to_rows([
                ['m' => ['a' => 1]],
                ['m' => ['b' => 2, 'c' => 3]],
            ], schema(map_schema('m', type_map(type_string(), type_integer())))), new NoopCodec())),
        );
    }

    public function test_encode_frame_of_a_structure_with_a_null_parent(): void
    {
        static::assertSame(
            [2, 2, 3, 2, 1, 2, 1, 0, 9, 16, 9, 32, 24],
            FrameContext::directory(new PhpBackend()->encodeFrame(array_to_rows([
                ['s' => ['a' => 1]],
                ['s' => null],
            ], schema(structure_schema('s', type_structure(['a' => type_integer()]), nullable: true))), new NoopCodec())),
        );
    }

    public function test_encode_frame_of_a_null_column_has_a_full_null_node_and_no_extent(): void
    {
        static::assertSame(
            '020000000100000000000000020000000200000000000000',
            bin2hex(new PhpBackend()->encodeFrame(array_to_rows([
                ['n' => null],
                ['n' => null],
            ], schema(null_schema('n'))), new NoopCodec())),
        );
    }

    public function test_encode_frame_of_a_batch_without_columns_keeps_its_row_count(): void
    {
        static::assertSame(
            '03000000000000000000000000000000',
            bin2hex(new PhpBackend()->encodeFrame(array_to_rows([[], [], []], schema()), new NoopCodec())),
        );
    }

    public function test_is_null_of_a_column_without_nulls_is_a_constant_column(): void
    {
        $column = new PhpBackend()->isNull(ColumnMother::of(int_schema('a', nullable: true), [1, 2]));

        static::assertInstanceOf(ConstantColumn::class, $column);
        static::assertSame([false, false], $column->values());
    }

    public function test_is_not_null_of_a_column_without_nulls_is_a_constant_column(): void
    {
        $column = new PhpBackend()->isNotNull(ColumnMother::of(int_schema('a', nullable: true), [1, 2]));

        static::assertInstanceOf(ConstantColumn::class, $column);
        static::assertSame([true, true], $column->values());
    }

    public function test_is_null_answers_per_row_and_never_null(): void
    {
        $column = new PhpBackend()->isNull(ColumnMother::of(int_schema('a', nullable: true), [1, null]));

        static::assertSame([false, true], $column->values());
        static::assertSame(0, $column->nullCount());
    }

    public function test_is_not_null_answers_per_row_and_never_null(): void
    {
        $column = new PhpBackend()->isNotNull(ColumnMother::of(int_schema('a', nullable: true), [1, null]));

        static::assertSame([true, false], $column->values());
        static::assertSame(0, $column->nullCount());
    }

    public function test_compare_negates_equality_and_keeps_null_unknown(): void
    {
        $column = new PhpBackend()->compare(
            ColumnMother::of(int_schema('a', nullable: true), [1, null, 3]),
            Operator::NOT_EQUAL,
            ColumnMother::of(int_schema('b'), [1, 2, 4]),
            'a',
            'b',
        );

        static::assertSame([false, null, true], $column->values());
        static::assertSame(1, $column->nullCount());
    }

    public function test_compare_orders_greater_than_as_the_swapped_less_than(): void
    {
        static::assertSame(
            [false, true, false],
            new PhpBackend()
                ->compare(
                    ColumnMother::of(int_schema('a'), [1, 2, 3]),
                    Operator::GREATER_THAN,
                    ColumnMother::of(int_schema('b'), [2, 1, 3]),
                    'a',
                    'b',
                )
                ->values(),
        );
    }

    public function test_compare_refuses_the_different_operator(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Comparison was built with an unsupported operator');

        new PhpBackend()->compare(
            ColumnMother::of(int_schema('a'), [1]),
            Operator::DIFFERENT,
            ColumnMother::of(int_schema('b'), [1]),
            'a',
            'b',
        );
    }

    public function test_compare_refuses_an_operator_a_comparison_does_not_support(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Comparison was built with an unsupported operator');

        new PhpBackend()->compare(
            ColumnMother::of(int_schema('a'), [1]),
            Operator::SPACE_SHIP,
            ColumnMother::of(int_schema('b'), [1]),
            'a',
            'b',
        );
    }

    public function test_add_of_two_integer_columns_is_an_integer_column(): void
    {
        $column = new PhpBackend()->add(
            ColumnMother::of(int_schema('a'), [1, -2]),
            ColumnMother::of(int_schema('b'), [2, 2]),
        );

        static::assertSame('integer', $column->type()->toString());
        static::assertSame([3, 0], $column->values());
    }

    public function test_subtract_with_a_float_side_is_a_float_column(): void
    {
        $column = new PhpBackend()->subtract(
            ColumnMother::of(int_schema('a'), [1, 3]),
            ColumnMother::of(float_schema('b'), [0.5, 3.0]),
        );

        static::assertSame('float', $column->type()->toString());
        static::assertSame([0.5, 0.0], $column->values());
    }

    public function test_multiply_refuses_an_integer_overflow_at_its_row(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIsOrContains('Multiply function integer overflow (row 1)');

        new PhpBackend()->multiply(
            ColumnMother::of(int_schema('a'), [2, PHP_INT_MAX]),
            ColumnMother::of(int_schema('b'), [2, 2]),
        );
    }

    public function test_modulo_folds_a_negative_remainder_under_a_positive_modulus(): void
    {
        static::assertSame(
            [2, 1],
            new PhpBackend()
                ->modulo(ColumnMother::of(int_schema('a'), [-7, 7]), ColumnMother::of(int_schema('b'), [3, 3]))
                ->values(),
        );
    }

    /**
     * @return Generator<string, array{Closure(Column, Column): Column, list<?string>, list<?bool>}>
     */
    public static function text_matches(): Generator
    {
        yield 'starts with' => [
            new PhpBackend()->startsWith(...),
            ['ab', 'a', null, '', 'xx', 'żó', 'bc'],
            [true, null, null, true, false, true, false],
        ];
        yield 'ends with' => [
            new PhpBackend()->endsWith(...),
            ['bc', 'a', null, '', 'xx', 'łw', 'ab'],
            [true, null, null, true, false, true, false],
        ];
        yield 'contains' => [
            new PhpBackend()->contains(...),
            ['b', 'a', null, '', 'xx', 'ół', 'ca'],
            [true, null, null, true, false, true, false],
        ];
    }

    /**
     * @param Closure(Column, Column): Column $match
     * @param list<?string> $needles
     * @param list<?bool> $expected
     */
    #[DataProvider('text_matches')]
    public function test_a_text_match_is_null_where_either_side_is_null(
        Closure $match,
        array $needles,
        array $expected,
    ): void {
        $column = $match(ColumnMother::of(str_schema('h', nullable: true), [
            'abc',
            null,
            'abc',
            'abc',
            'x',
            'żółw',
            'abc',
        ]), ColumnMother::of(str_schema('n', nullable: true), $needles));

        static::assertSame([$expected, 2, 'boolean'], [
            $column->values(),
            $column->nullCount(),
            $column->type()->toString(),
        ]);
    }

    /**
     * @return Generator<string, array{Closure(Column, Column): Column, list<?bool>}>
     */
    public static function constant_needle_matches(): Generator
    {
        yield 'starts with' => [new PhpBackend()->startsWith(...), [true, false, null]];
        yield 'ends with' => [new PhpBackend()->endsWith(...), [false, true, null]];
        yield 'contains' => [new PhpBackend()->contains(...), [true, true, null]];
    }

    /**
     * @param Closure(Column, Column): Column $match
     * @param list<?bool> $expected
     */
    #[DataProvider('constant_needle_matches')]
    public function test_a_text_match_takes_a_constant_needle(Closure $match, array $expected): void
    {
        static::assertSame(
            $expected,
            $match(
                ColumnMother::of(str_schema('h', nullable: true), ['abc', 'cab', null]),
                new PhpBackend()->constant(str_schema('n'), 'ab', 3),
            )->values(),
        );
    }

    /**
     * @return Generator<string, array{Closure(Column, Column): Column}>
     */
    public static function text_match_kernels(): Generator
    {
        yield 'starts with' => [new PhpBackend()->startsWith(...)];
        yield 'ends with' => [new PhpBackend()->endsWith(...)];
        yield 'contains' => [new PhpBackend()->contains(...)];
    }

    /**
     * @param Closure(Column, Column): Column $match
     */
    #[DataProvider('text_match_kernels')]
    public function test_a_text_match_of_an_empty_column_is_an_empty_boolean_column(Closure $match): void
    {
        $column = $match(ColumnMother::of(str_schema('h'), []), ColumnMother::of(str_schema('n'), []));

        static::assertSame([[], 0, 'boolean'], [$column->values(), $column->nullCount(), $column->type()->toString()]);
    }

    public function test_sort_keeps_rows_with_equal_keys_in_input_order(): void
    {
        static::assertSame(
            ['b', 'd', 'a', 'c'],
            new PhpBackend()
                ->sort(
                    array_to_rows(
                        [
                            ['k' => 2, 'v' => 'a'],
                            ['k' => 1, 'v' => 'b'],
                            ['k' => 2, 'v' => 'c'],
                            ['k' => 1, 'v' => 'd'],
                        ],
                        schema(int_schema('k'), str_schema('v')),
                        new PhpBackend(),
                    ),
                    [new SortColumn('k')],
                )
                ->reduceToArray('v'),
        );
    }

    public function test_sort_puts_nulls_where_the_column_asks(): void
    {
        static::assertSame(
            [3, 1, null],
            new PhpBackend()
                ->sort(
                    array_to_rows(
                        [['k' => 1], ['k' => null], ['k' => 3]],
                        schema(int_schema('k', nullable: true)),
                        new PhpBackend(),
                    ),
                    [new SortColumn('k', SortOrder::DESC, NullsOrder::LAST)],
                )
                ->reduceToArray('k'),
        );
    }

    /**
     * @return Generator<string, array{list<array<string, mixed>>, Schema, list<string>, list<string>, int<1, max>, int<0, 24>}>
     */
    public static function partitions(): Generator
    {
        yield 'one key' => [
            [
                ['k' => 1, 'v' => 'a'],
                ['k' => 2, 'v' => 'b'],
                ['k' => 1, 'v' => 'c'],
                ['k' => 3, 'v' => 'd'],
                ['k' => 2, 'v' => 'e'],
            ],
            schema(int_schema('k'), str_schema('v')),
            ['k'],
            [
                "\x02\x01\x00\x00\x00\x00\x00\x00\x00",
                "\x02\x02\x00\x00\x00\x00\x00\x00\x00",
                "\x02\x01\x00\x00\x00\x00\x00\x00\x00",
                "\x02\x03\x00\x00\x00\x00\x00\x00\x00",
                "\x02\x02\x00\x00\x00\x00\x00\x00\x00",
            ],
            4,
            0,
        ];
        yield 'a composite key' => [
            [
                ['k' => 1, 's' => 'a', 'v' => 'a'],
                ['k' => 1, 's' => 'b', 'v' => 'b'],
                ['k' => 1, 's' => 'a', 'v' => 'c'],
            ],
            schema(int_schema('k'), str_schema('s'), str_schema('v')),
            ['k', 's'],
            [
                "\x02\x01\x00\x00\x00\x00\x00\x00\x00\x04\x01\x00\x00\x00\x00\x00\x00\x00a",
                "\x02\x01\x00\x00\x00\x00\x00\x00\x00\x04\x01\x00\x00\x00\x00\x00\x00\x00b",
                "\x02\x01\x00\x00\x00\x00\x00\x00\x00\x04\x01\x00\x00\x00\x00\x00\x00\x00a",
            ],
            16,
            8,
        ];
        yield 'null keys' => [
            [['k' => null, 'v' => 'a'], ['k' => 7, 'v' => 'b'], ['k' => null, 'v' => 'c']],
            schema(int_schema('k', nullable: true), str_schema('v')),
            ['k'],
            ["\x00", "\x02\x07\x00\x00\x00\x00\x00\x00\x00", "\x00"],
            4,
            24,
        ];
    }

    /**
     * @param list<array<string, mixed>> $data
     * @param list<string> $keyColumns
     * @param list<string> $keys the KeyEncoder key of each row
     * @param int<1, max> $buckets
     * @param int<0, 24> $hashOffset
     */
    #[DataProvider('partitions')]
    public function test_partition_puts_each_row_in_the_bucket_of_its_key_in_row_order(
        array $data,
        Schema $schema,
        array $keyColumns,
        array $keys,
        int $buckets,
        int $hashOffset,
    ): void {
        $rows = array_to_rows($data, $schema, new PhpBackend());
        $routing = new HashBucketing(
            new KeyEncoder([]),
            $buckets,
            new NativePHPRandomValueGenerator(),
            'bucket',
            $hashOffset,
        );
        $expected = [];

        foreach ($keys as $row => $key) {
            $expected[$routing->indexOf($key)][] = $data[$row]['v'];
        }

        static::assertSame($expected, array_map(
            static fn(Rows $part): array => $part->reduceToArray('v'),
            new PhpBackend()->partition(
                $rows,
                array_map(static fn(string $name) => $rows->column($name), $keyColumns),
                $buckets,
                $hashOffset,
            ),
        ));
    }

    public function test_partition_into_one_bucket_is_the_batch_itself(): void
    {
        $rows = array_to_rows([['k' => 1], ['k' => 2]], schema(int_schema('k')), new PhpBackend());

        static::assertSame([0 => $rows], new PhpBackend()->partition($rows, [$rows->column('k')], 1, 0));
    }

    public function test_partition_of_an_empty_batch_has_no_bucket(): void
    {
        $rows = Rows::empty(schema(int_schema('k')), new PhpBackend());

        static::assertSame([], new PhpBackend()->partition($rows, [$rows->column('k')], 4, 0));
    }

    public function test_partition_of_an_empty_batch_into_one_bucket_has_no_bucket(): void
    {
        $rows = Rows::empty(schema(int_schema('k')), new PhpBackend());

        static::assertSame([], new PhpBackend()->partition($rows, [$rows->column('k')], 1, 0));
    }

    public function test_partition_refuses_a_bucket_count_below_one_even_for_an_empty_batch(): void
    {
        $rows = Rows::empty(schema(int_schema('k')), new PhpBackend());

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Buckets count must be greater than 0, given: 0');

        // @mago-ignore analysis:invalid-argument
        new PhpBackend()->partition($rows, [$rows->column('k')], 0, 0);
    }

    public function test_partition_refuses_a_hash_offset_outside_zero_to_twenty_four_even_for_an_empty_batch(): void
    {
        $rows = Rows::empty(schema(int_schema('k')), new PhpBackend());

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Hash offset must be between 0 and 24, given: 25');

        // @mago-ignore analysis:invalid-argument
        new PhpBackend()->partition($rows, [$rows->column('k')], 4, 25);
    }

    public function test_row_hashes_are_the_xxh128_of_the_row_form(): void
    {
        $rows = array_to_rows(
            [['a' => 1, 'b' => null], ['a' => 2, 'b' => null]],
            schema(int_schema('a'), str_schema('b', true)),
        );

        static::assertSame(
            ['8e18789eac90baf2a1f6bc7cceafa11a', 'e406cdb168be00960a58088d91a960c5'],
            new PhpBackend()
                ->rowHashes($rows->columns(), 2)
                ->physicals(),
        );
        static::assertSame(
            ['99aa06d3014798d86001c324468d497f'],
            new PhpBackend()
                ->rowHashes([], 1)
                ->physicals(),
        );
    }

    public function test_row_hashes_ignore_the_column_order(): void
    {
        $rows = array_to_rows([['a' => 1, 'b' => 'x']], schema(int_schema('a'), str_schema('b')));

        static::assertSame(
            new PhpBackend()
                ->rowHashes(['a' => $rows->column('a'), 'b' => $rows->column('b')], 1)
                ->physicals(),
            new PhpBackend()
                ->rowHashes(['b' => $rows->column('b'), 'a' => $rows->column('a')], 1)
                ->physicals(),
        );
    }
}
