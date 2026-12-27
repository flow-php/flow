<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use DateTime;
use DateTimeImmutable;
use Flow\ClickHouse\Client\ParameterText;
use Flow\ClickHouse\Tests\Fixtures\Priority;
use Generator;
use InvalidArgumentException;
use Override;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use PropertyHookType;
use stdClass;
use Stringable;

use function get_debug_type;
use function ini_get;
use function ini_set;
use function preg_quote;
use function str_ends_with;

use const INF;
use const NAN;
use const PHP_FLOAT_MAX;
use const PHP_INT_MAX;
use const PHP_INT_MIN;

final class ParameterTextTest extends TestCase
{
    public static function dates(): Generator
    {
        $summer = new DateTimeImmutable('2026-07-15 12:34:56.123456 Europe/Warsaw');
        $first = new DateTimeImmutable('1234-01-02 00:00:00 UTC');

        yield 'DateTime' => ['DateTime', $summer, '1784111696'];
        yield 'DateTime with a zone' => ["DateTime('Asia/Tokyo')", $summer, '1784111696'];
        yield 'DateTime in lower case' => ['datetime', $summer, '1784111696'];
        yield 'DateTime32' => ['DateTime32', $summer, '1784111696'];
        yield 'DateTime, first second' => ['DateTime', new DateTimeImmutable('@0'), '0000000000'];
        yield 'DateTime, last second' => ['DateTime', new DateTimeImmutable('@4294967295.999999'), '4294967295'];
        yield 'DateTime64' => ['DateTime64', $summer, '1784111696.123456'];
        yield 'DateTime64(6) with a zone' => ["DateTime64(6, 'Europe/Warsaw')", $summer, '1784111696.123456'];
        yield 'DateTime64, first year' => [
            'DateTime64(3)',
            new DateTimeImmutable('0001-01-01 UTC'),
            '-62135596800.000000',
        ];
        yield 'DateTime64, last year' => [
            'DateTime64(3)',
            new DateTimeImmutable('9999-12-31 23:59:59 UTC'),
            '253402300799.000000',
        ];
        yield 'DateTime64 at zero' => ['DateTime64(3)', new DateTimeImmutable('@0'), '0000000000.000000'];
        yield 'DateTime64 after zero' => ['DateTime64(3)', new DateTimeImmutable('@0.5'), '0000000000.500000'];
        yield 'DateTime64, one second before zero' => [
            'DateTime64(3)',
            new DateTimeImmutable('@-1'),
            '-0000000001.000000',
        ];
        yield 'DateTime64 before zero with a fraction' => [
            'DateTime64(3)',
            new DateTimeImmutable('1969-12-31 23:39:25.750000 UTC'),
            '-0000001234.250000',
        ];
        yield 'Date' => ['Date', new DateTimeImmutable('2026-07-15 00:30:00 Europe/Warsaw'), '2026-07-15'];
        yield 'Date, first day' => ['Date', new DateTimeImmutable('1970-01-01'), '1970-01-01'];
        yield 'Date, last day' => ['Date', new DateTimeImmutable('2149-06-06 23:59:59'), '2149-06-06'];
        yield 'Date32' => ['Date32', $first, '1234-01-02'];
        yield 'Nullable' => ['Nullable(Date32)', $first, '1234-01-02'];
        yield 'LowCardinality' => ['LowCardinality( Nullable( Date ) )', $summer, '2026-07-15'];
        yield 'Array' => ['Array(DateTime)', [$summer, $summer], "['1784111696','1784111696']"];
        yield 'Array with null' => ['Array(Nullable(DateTime64(6)))', [$summer, null], "['1784111696.123456',NULL]"];
        yield 'nested Array' => ["Array(Array(DateTime64(6, 'UTC')))", [[$summer]], "[['1784111696.123456']]"];
        yield 'mutable date' => ['Date', new DateTime('2026-07-15 UTC'), '2026-07-15'];
        yield 'alias of DateTime' => ['TIMESTAMP', $summer, '1784111696'];
    }

    #[TestWith(['INT', 3_000_000_000, '3000000000, and Int32 holds'])]
    #[TestWith(['int', 3_000_000_000, '3000000000, and Int32 holds'])]
    #[TestWith(['INT UNSIGNED', 4_294_967_296, '4294967296, and UInt32 holds'])]
    #[TestWith(["INT \n UNSIGNED", 4_294_967_296, '4294967296, and UInt32 holds'])]
    #[TestWith(['BIGINT', '9223372036854775808', '9223372036854775808, and Int64 holds'])]
    #[TestWith(['FLOAT', 1.0e+300, '1.0e+300, and Float32 holds'])]
    #[TestWith(['NUMERIC(10, 2)', '1.239', '1.239, and Decimal(10, 2) holds 2 digits'])]
    #[TestWith(['Nullable( DEC(10, 2) )', '1.239', '1.239, and Decimal(10, 2) holds 2 digits'])]
    #[TestWith(['Array(INT)', [3_000_000_000], '3000000000, and Int32 holds'])]
    #[TestWith(['Map(VARCHAR(10), TINYINT)', ['k' => 200], '200, and Int8 holds'])]
    #[TestWith(['Tuple(int INT, `INT` TINYINT)', ['int' => 1, 'INT' => 200], '200, and Int8 holds'])]
    #[TestWith(['SimpleAggregateFunction(max, TINYINT)', 200, '200, and Int8 holds'])]
    public function test_an_alias_of_a_type_has_the_range_of_the_type(string $type, mixed $value, string $message): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageMatches('/^Parameter "x" is ' . preg_quote($message, '/') . '/i');

        new ParameterText("SELECT {x:{$type}}")->of('x', $value);
    }

    public function test_an_alias_keeps_the_names_of_tuple_fields_and_quoted_texts(): void
    {
        static::assertSame("(1,'INT')", new ParameterText(
            "SELECT {x:Tuple(int INT, `text` Enum8('INT' = 1))}",
        )->of('x', [
            'int' => 1,
            'text' => 'INT',
        ]));
    }

    public static function values(): Generator
    {
        $stringable = new class implements Stringable {
            #[Override]
            public function __toString(): string
            {
                return "it's";
            }
        };

        yield 'null' => [null, '\N'];
        yield 'true' => [true, 'true'];
        yield 'false' => [false, 'false'];
        yield 'date' => [new DateTimeImmutable('2026-01-02 03:04:05.123456+02:00'), '2026-01-02T01:04:05.123456+00:00'];
        yield 'int' => [PHP_INT_MAX, '9223372036854775807'];
        yield 'negative int' => [PHP_INT_MIN, '-9223372036854775808'];
        yield 'float' => [1.5, '1.5'];
        yield 'whole float' => [1.0, '1'];
        yield 'float with 17 digits' => [0.1 + 0.2, '0.30000000000000004'];
        yield 'large float' => [1.7976931348623157e308, '1.7976931348623157E+308'];
        yield 'small float' => [5e-324, '5.0E-324'];
        yield 'NaN' => [NAN, 'nan'];
        yield 'Inf' => [INF, 'inf'];
        yield 'negative Inf' => [-INF, '-inf'];
        yield 'empty text' => ['', ''];
        yield 'text' => ["a\tb\nc\\d'e\"f\r\0g", 'a\tb\nc\\\\d\'e"f\r\0g'];
        yield 'text that looks like null' => ['\N', '\\\\N'];
        yield 'text that is not UTF-8' => ["\xFF", "\xFF"];
        yield 'backed enum' => [PropertyHookType::Get, 'get'];
        yield 'backed enum of int' => [Priority::HIGH, '10'];
        yield 'Stringable' => [$stringable, "it's"];
        yield 'empty list' => [[], '[]'];
        yield 'list with null' => [[1, null, 3], '[1,NULL,3]'];
        yield 'list of bools' => [[true, false], '[true,false]'];
        yield 'list of floats' => [[0.1, NAN, INF, -INF], '[0.1,nan,inf,-inf]'];
        yield 'list of texts' => [["a\tb\nc\\d'e\"f\r\0g", 'x'], '[\'a\tb\nc\\\\d\\\'e"f\r\0g\',\'x\']'];
        yield 'list of Stringable' => [[$stringable], "['it\\'s']"];
        yield 'list of backed enums' => [[PropertyHookType::Get, Priority::HIGH], "['get','10']"];
        yield 'nested list' => [[[1, 2], [], [3]], '[[1,2],[],[3]]'];
        yield 'nested list of texts' => [[['a'], ["it's"]], "[['a'],['it\\'s']]"];
    }

    #[DataProvider('values')]
    public function test_text_of_a_value(mixed $value, string $text): void
    {
        static::assertSame($text, new ParameterText('SELECT {x:String}')->of('x', $value));
    }

    #[DataProvider('dates')]
    public function test_text_of_a_date_depends_on_the_placeholder(string $type, mixed $value, string $text): void
    {
        static::assertSame($text, new ParameterText('SELECT {x:' . $type . '}')->of('x', $value));
    }

    #[TestWith(['Array(UInt64)', ['18446744073709551615', '0'], '[18446744073709551615,0]'])]
    #[TestWith(['Array(Int256)', ['-5'], '[-5]'])]
    #[TestWith(['Array(Decimal(18, 2))', ['19.50', '-0.01'], '[19.50,-0.01]'])]
    #[TestWith(['Array(Decimal64(2))', ['19.50'], '[19.50]'])]
    #[TestWith(['Array(LowCardinality(Nullable(UInt64)))', ['1', null, 2], '[1,NULL,2]'])]
    #[TestWith(['Array(Array(UInt64))', [['1'], ['2']], '[[1],[2]]'])]
    #[TestWith(['Array(Float64)', ['1.5', '1.0E+22', '1e-7', 'nan', 'inf', '-inf'], '[1.5,1.0E+22,1e-7,nan,inf,-inf]'])]
    #[TestWith(['Array(BFloat16)', ['1.5'], '[1.5]'])]
    #[TestWith(['Array(UInt64)', ['1e3', 'nan', 'inf'], "['1e3','nan','inf']"])]
    #[TestWith(['Array(Decimal(18, 2))', ['1e3', 'nan'], "['1e3','nan']"])]
    #[TestWith([
        'Array(UInt64)',
        ['1,2', '1]', "1'", '1 ', ' 1', "1\n", '', '+1', '.5', '1.', '0x1F', 'NULL'],
        "['1,2','1]','1\\'','1 ',' 1','1\\n','','+1','.5','1.','0x1F','NULL']",
    ])]
    #[TestWith([
        'Array(Float64)',
        ['1,2', '1]', "1'", '1 ', "nan\n", '-nan', 'NULL'],
        "['1,2','1]','1\\'','1 ','nan\\n','-nan','NULL']",
    ])]
    #[TestWith(['Array(String)', ['1', '1.5', 'nan'], "['1','1.5','nan']"])]
    #[TestWith(['Array(IntervalDay)', ['1'], "['1']"])]
    public function test_a_string_in_a_list_of_numbers(string $type, array $value, string $text): void
    {
        static::assertSame($text, new ParameterText('SELECT {x:' . $type . '}')->of('x', $value));
    }

    #[TestWith(['SELECT 1'])]
    #[TestWith(['SELECT {x:Array(UInt64)}, {x:Array(String)}'])]
    public function test_a_string_in_a_list_keeps_its_quotes_without_one_number_type(string $sql): void
    {
        static::assertSame("['1']", new ParameterText($sql)->of('x', ['1']));
    }

    public static function integer_ranges(): Generator
    {
        yield 'UInt8' => ['UInt8', '0', '255', '256', '-1'];
        yield 'Int8' => ['Int8', '-128', '127', '128', '-129'];
        yield 'UInt16' => ['UInt16', '0', '65535', '65536', '-1'];
        yield 'Int16' => ['Int16', '-32768', '32767', '32768', '-32769'];
        yield 'UInt32' => ['UInt32', '0', '4294967295', '4294967296', '-1'];
        yield 'Int32' => ['Int32', '-2147483648', '2147483647', '2147483648', '-2147483649'];
        yield 'UInt64' => ['UInt64', '0', '18446744073709551615', '18446744073709551616', '-1'];
        yield 'Int64' => [
            'Int64',
            '-9223372036854775808',
            '9223372036854775807',
            '9223372036854775808',
            '-9223372036854775809',
        ];
        yield 'UInt128' => [
            'UInt128',
            '0',
            '340282366920938463463374607431768211455',
            '340282366920938463463374607431768211456',
            '-1',
        ];
        yield 'Int128' => [
            'Int128',
            '-170141183460469231731687303715884105728',
            '170141183460469231731687303715884105727',
            '170141183460469231731687303715884105728',
            '-170141183460469231731687303715884105729',
        ];
        yield 'UInt256' => [
            'UInt256',
            '0',
            '115792089237316195423570985008687907853269984665640564039457584007913129639935',
            '115792089237316195423570985008687907853269984665640564039457584007913129639936',
            '-1',
        ];
        yield 'Int256' => [
            'Int256',
            '-57896044618658097711785492504343953926634992332820282019728792003956564819968',
            '57896044618658097711785492504343953926634992332820282019728792003956564819967',
            '57896044618658097711785492504343953926634992332820282019728792003956564819968',
            '-57896044618658097711785492504343953926634992332820282019728792003956564819969',
        ];
    }

    #[DataProvider('integer_ranges')]
    public function test_an_integer_has_to_fit_its_placeholder(
        string $type,
        string $min,
        string $max,
        string $above,
        string $below,
    ): void {
        $text = new ParameterText('SELECT {x:' . $type . '}');

        static::assertSame($min, $text->of('x', $min));
        static::assertSame($max, $text->of('x', $max));

        foreach ([$above, $max . '0', $below] as $value) {
            try {
                $text->of('x', $value);
                static::fail($type . ' does not hold ' . $value);
            } catch (InvalidArgumentException $e) {
                static::assertStringStartsWith(
                    'Parameter "x" is ' . $value . ', and ' . $type . ' holds ' . $min . ' to ' . $max . '. ',
                    $e->getMessage(),
                );
            }
        }
    }

    #[TestWith(['UInt8', 256, '256, and UInt8 holds 0 to 255. Use a wider placeholder type, for example {x:UInt16}.'])]
    #[TestWith([
        'UInt8',
        '65536',
        '65536, and UInt8 holds 0 to 255. Use a wider placeholder type, for example {x:UInt32}.',
    ])]
    #[TestWith([
        'UInt8',
        256.0,
        '256, and UInt8 holds 0 to 255. Use a wider placeholder type, for example {x:UInt16}.',
    ])]
    #[TestWith(['UInt8', -1, '-1, and UInt8 holds 0 to 255. Use a wider placeholder type, for example {x:Int8}.'])]
    #[TestWith(['Int8', 128, '128, and Int8 holds -128 to 127. Use a wider placeholder type, for example {x:Int16}.'])]
    #[TestWith([
        'Nullable(UInt8)',
        256,
        '256, and UInt8 holds 0 to 255. Use a wider placeholder type, for example {x:UInt16}.',
    ])]
    #[TestWith([
        'Array(UInt8)',
        [1, 256],
        '256, and UInt8 holds 0 to 255. Use a wider placeholder type, for example {x:UInt16}.',
    ])]
    #[TestWith([
        'Array(UInt8)',
        ['1', '256'],
        '256, and UInt8 holds 0 to 255. Use a wider placeholder type, for example {x:UInt16}.',
    ])]
    #[TestWith([
        'Array(Array(LowCardinality(Nullable(UInt8))))',
        [[null], [256]],
        '256, and UInt8 holds 0 to 255. Use a wider placeholder type, for example {x:UInt16}.',
    ])]
    #[TestWith([
        'UInt256',
        '115792089237316195423570985008687907853269984665640564039457584007913129639936',
        '115792089237316195423570985008687907853269984665640564039457584007913129639936, and UInt256 holds 0 to 115792089237316195423570985008687907853269984665640564039457584007913129639935. No integer type of ClickHouse holds this value.',
    ])]
    #[TestWith([
        'Decimal(18, 2)',
        '1.239',
        '1.239, and Decimal(18, 2) holds 2 digits after the point. Round the value first, or use a placeholder with a larger scale.',
    ])]
    #[TestWith([
        'Decimal(18, 2)',
        -1.239,
        '-1.239, and Decimal(18, 2) holds 2 digits after the point. Round the value first, or use a placeholder with a larger scale.',
    ])]
    #[TestWith([
        'Decimal32(2)',
        1.5e-7,
        '1.5E-7, and Decimal32(2) holds 2 digits after the point. Round the value first, or use a placeholder with a larger scale.',
    ])]
    #[TestWith([
        'Decimal64( 2 )',
        '1.239',
        '1.239, and Decimal64( 2 ) holds 2 digits after the point. Round the value first, or use a placeholder with a larger scale.',
    ])]
    #[TestWith([
        'Decimal128(2)',
        '1.239',
        '1.239, and Decimal128(2) holds 2 digits after the point. Round the value first, or use a placeholder with a larger scale.',
    ])]
    #[TestWith([
        'Decimal256(2)',
        '1.239',
        '1.239, and Decimal256(2) holds 2 digits after the point. Round the value first, or use a placeholder with a larger scale.',
    ])]
    #[TestWith([
        'Decimal(18)',
        '1.5',
        '1.5, and Decimal(18) holds 0 digits after the point. Round the value first, or use a placeholder with a larger scale.',
    ])]
    #[TestWith([
        'Decimal',
        '1.5',
        '1.5, and Decimal holds 0 digits after the point. Round the value first, or use a placeholder with a larger scale.',
    ])]
    #[TestWith([
        'Array(Nullable(Decimal(18, 2)))',
        [null, '1.239'],
        '1.239, and Decimal(18, 2) holds 2 digits after the point. Round the value first, or use a placeholder with a larger scale.',
    ])]
    #[TestWith(['Float32', 1e300, '1.0E+300, and Float32 holds -3.4028235E+38 to 3.4028235E+38.'])]
    #[TestWith(['Nullable(Float32)', '-1e300', '-1e300, and Float32 holds -3.4028235E+38 to 3.4028235E+38.'])]
    #[TestWith([
        'Array(Float32)',
        [1.5, 3.40282357e38],
        '3.40282357E+38, and Float32 holds -3.4028235E+38 to 3.4028235E+38.',
    ])]
    #[TestWith([
        'Array(Map(String, Float32))',
        [['a' => 1e300]],
        '1.0E+300, and Float32 holds -3.4028235E+38 to 3.4028235E+38.',
    ])]
    #[TestWith(['Tuple(a Float32)', ['a' => 1e300], '1.0E+300, and Float32 holds -3.4028235E+38 to 3.4028235E+38.'])]
    #[TestWith(['BFloat16', 1e300, '1.0E+300, and BFloat16 holds -3.3895314E+38 to 3.3895314E+38.'])]
    #[TestWith(['Float64', '1e999', '1e999, and Float64 holds -1.7976931348623157E+308 to 1.7976931348623157E+308.'])]
    public function test_a_number_that_the_placeholder_cannot_hold(string $type, mixed $value, string $message): void
    {
        $this->expectExceptionObject(new InvalidArgumentException('Parameter "x" is ' . $message));

        new ParameterText('SELECT {x:' . $type . '}')->of('x', $value);
    }

    public function test_a_number_has_to_fit_all_placeholders_of_its_name(): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'Parameter "x" is 256, and UInt8 holds 0 to 255. Use a wider placeholder type, for example {x:UInt16}.',
            ),
        );

        new ParameterText('SELECT {x:UInt64}, {x:UInt8}')->of('x', 256);
    }

    #[TestWith(['Decimal(18, 2)', '1.2300', '1.2300'])]
    #[TestWith(['Decimal(18, 2)', '1.23', '1.23'])]
    #[TestWith(['Decimal(18, 2)', '1200', '1200'])]
    #[TestWith(['Decimal(18, 2)', '0.000', '0.000'])]
    #[TestWith(['Decimal(18, 2)', '1.25E+1', '1.25E+1'])]
    #[TestWith(['Decimal(18, 2)', '1.239E+1', '1.239E+1'])]
    #[TestWith(['Decimal(18, 2)', '100E-3', '100E-3'])]
    #[TestWith(['Decimal(18, 2)', 1e22, '1.0E+22'])]
    #[TestWith(['Decimal(18, 2)', 'text', 'text'])]
    #[TestWith(['UInt8', 1.5, '1.5'])]
    #[TestWith(['UInt8', '1.5', '1.5'])]
    #[TestWith(['UInt8', '0000255', '0000255'])]
    #[TestWith(['UInt8', '-0', '-0'])]
    #[TestWith(['UInt8', '256 ', '256 '])]
    #[TestWith(['UInt8', true, '1'])]
    #[TestWith(['Float64', '1.239', '1.239'])]
    #[TestWith(['String', '256', '256'])]
    #[TestWith(['IntervalDay', 256, '256'])]
    #[TestWith(['Map(String, UInt8)', 256, '256'])]
    #[TestWith(['Float32', INF, 'inf'])]
    #[TestWith(['Float32', -INF, '-inf'])]
    #[TestWith(['Array(Float32)', [NAN, 'inf', 0.1], '[nan,inf,0.1]'])]
    #[TestWith(['Float32', 3.4028235677973362e38, '3.4028235677973362E+38'])]
    #[TestWith(['Float64', PHP_FLOAT_MAX, '1.7976931348623157E+308'])]
    #[TestWith(['String', '1e999', '1e999'])]
    public function test_a_number_that_is_not_refused(string $type, mixed $value, string $text): void
    {
        static::assertSame($text, new ParameterText('SELECT {x:' . $type . '}')->of('x', $value));
    }

    public function test_float_text_does_not_depend_on_the_ini_precision(): void
    {
        $serializePrecision = ini_get('serialize_precision');
        $precision = ini_get('precision');
        ini_set('serialize_precision', '5');
        ini_set('precision', '5');

        try {
            static::assertSame('0.30000000000000004', new ParameterText('SELECT {x:Float64}')->of('x', 0.1 + 0.2));
        } finally {
            ini_set('serialize_precision', $serializePrecision);
            ini_set('precision', $precision);
        }
    }

    #[TestWith(["SELECT { x : DateTime64( 6, 'Europe/Warsaw' ) }"])]
    #[TestWith(["SELECT '{x:Date}', {x:DateTime64(6)}"])]
    #[TestWith(["SELECT 'it\\'s {x:Date}', {x:DateTime64(6)}"])]
    #[TestWith(["SELECT 'it''s {x:Date}', {x:DateTime64(6)}"])]
    #[TestWith(['SELECT 1 AS "{x:Date}", {x:DateTime64(6)}'])]
    #[TestWith(['SELECT 1 AS `{x:Date}`, {x:DateTime64(6)}'])]
    #[TestWith(["SELECT 1 -- it's {x:Date}\n, {x:DateTime64(6)}"])]
    #[TestWith(["SELECT 1 # it's {x:Date}\n, {x:DateTime64(6)}"])]
    #[TestWith(["SELECT 1 /* it's\n {x:Date} */, {x:DateTime64(6)}"])]
    #[TestWith(["SELECT 1 /* it's /* ** / */ {x:Date} */, {x:DateTime64(6)}"])]
    #[TestWith(['SELECT $a$ {x:Date} $a$, {x:DateTime64(6)}'])]
    #[TestWith(["SELECT {'x':1}, {m:Map(String, Array(UInt8))}, {e:Enum8('}' = 1)}, {x:DateTime64(6)}"])]
    #[TestWith(['SELECT {x:DateTime64(6)}, {x:DateTime64(3)}'])]
    public function test_the_placeholder_is_found_in_the_query(string $sql): void
    {
        static::assertSame('1784111696.123456', new ParameterText($sql)->of(
            'x',
            new DateTimeImmutable('2026-07-15 12:34:56.123456 Europe/Warsaw'),
        ));
    }

    #[TestWith([
        'DateTime',
        '2107-01-01 02:00:00 +02:00',
        'Parameter "at" is 2107-01-01 00:00:00 UTC, and DateTime holds at most 2106-02-07 06:28:15 UTC. Use a DateTime64 placeholder: {at:DateTime64(6)}.',
    ])]
    #[TestWith([
        "DateTime('Asia/Tokyo')",
        '2106-02-07 06:28:16 UTC',
        'Parameter "at" is 2106-02-07 06:28:16 UTC, and DateTime holds at most 2106-02-07 06:28:15 UTC. Use a DateTime64 placeholder: {at:DateTime64(6)}.',
    ])]
    #[TestWith([
        'DateTime',
        '1969-12-31 23:59:59.900000 UTC',
        'Parameter "at" is 1969-12-31 23:59:59 UTC, and DateTime holds nothing before 1970-01-01 00:00:00 UTC. Use a DateTime64 placeholder: {at:DateTime64(6)}.',
    ])]
    #[TestWith([
        'DateTime64(6)',
        '1969-12-31 23:59:59.000001 UTC',
        'Parameter "at" is 1969-12-31 23:59:59.000001 UTC, and ClickHouse loses the sign of a time in the last second before 1970-01-01 00:00:00 UTC. Write this time into the query: toDateTime64(\'1969-12-31 23:59:59.000001\', 6, \'UTC\').',
    ])]
    #[TestWith([
        'DateTime64(3)',
        '0000-12-31 23:59:59 UTC',
        'Parameter "at" is 0000-12-31 23:59:59 UTC, and ClickHouse reads only the years 1 to 9999 for DateTime64.',
    ])]
    #[TestWith([
        'DateTime64(3)',
        '-0044-03-15 UTC',
        'Parameter "at" is -0044-03-15 00:00:00 UTC, and ClickHouse reads only the years 1 to 9999 for DateTime64.',
    ])]
    #[TestWith([
        'Array(Nullable(DateTime64(6)))',
        '9999-12-31 23:59:59 -05:00',
        'Parameter "at" is 10000-01-01 04:59:59 UTC, and ClickHouse reads only the years 1 to 9999 for DateTime64.',
    ])]
    #[TestWith([
        'Date',
        '1969-12-31',
        'Parameter "at" is 1969-12-31, and Date holds 1970-01-01 to 2149-06-06. Use a Date32 placeholder: {at:Date32}.',
    ])]
    #[TestWith([
        'Date',
        '2149-06-07',
        'Parameter "at" is 2149-06-07, and Date holds 1970-01-01 to 2149-06-06. Use a Date32 placeholder: {at:Date32}.',
    ])]
    #[TestWith([
        'Date',
        '+20260-01-01',
        'Parameter "at" is 20260-01-01, and Date holds 1970-01-01 to 2149-06-06. Use a Date32 placeholder: {at:Date32}.',
    ])]
    #[TestWith([
        'UUID',
        '2026-01-01',
        'Parameter "at" is a date, and its placeholder has the type UUID. A date needs a placeholder of the type Date, Date32, DateTime or DateTime64, for example {at:DateTime64(6)}.',
    ])]
    #[TestWith([
        'Array(UInt64)',
        '2026-01-01',
        'Parameter "at" is a date, and its placeholder has the type Array(UInt64). A date needs a placeholder of the type Date, Date32, DateTime or DateTime64, for example {at:DateTime64(6)}.',
    ])]
    public function test_a_date_that_the_placeholder_cannot_hold(string $type, string $date, string $message): void
    {
        $this->expectExceptionObject(new InvalidArgumentException($message));

        new ParameterText('SELECT {at:' . $type . '}')->of('at', new DateTimeImmutable($date));
    }

    #[TestWith(['Date', '1970-01-01'])]
    #[TestWith(['Date', '2149-06-06'])]
    #[TestWith(['Date32', '1234-01-02'])]
    #[TestWith(['DateTime', '1970-01-01 00:00:00'])]
    #[TestWith(['DateTime', '2106-02-07 06:28:15'])]
    #[TestWith(["DateTime('Asia/Tokyo')", '1970-01-01 09:00:00'])]
    #[TestWith(["DateTime('Asia/Tokyo')", '2106-02-07 15:28:15'])]
    #[TestWith(["DateTime('Unknown/Zone')", '2026-07-15 10:00:00'])]
    #[TestWith(['Date32', '0000-01-01'])]
    #[TestWith(['Date32', '9999-12-31'])]
    #[TestWith(["DateTime64(3, 'Asia/Tokyo')", '0001-01-01 00:00:00'])]
    #[TestWith(['DateTime64(3)', '9999-12-31 23:59:59'])]
    #[TestWith(['DateTime64(6)', '1969-12-31 23:59:59.5'])]
    #[TestWith(['DateTime64(9)', '2026-07-15T10:00:00.123456789'])]
    #[TestWith(['LowCardinality(Nullable(Date))', '2026-07-15'])]
    #[TestWith(['String', 'tomorrow'])]
    public function test_a_date_text_is_sent_as_it_is(string $type, string $value): void
    {
        $text = new ParameterText('SELECT {at:' . $type . '}');

        static::assertSame($value, $text->of('at', $value));
        static::assertSame("[['" . $value . "'],NULL]", $text->of('at', [[$value], null]));
    }

    #[TestWith([
        'Date',
        '2300-01-01',
        'is 2300-01-01, and Date holds 1970-01-01 to 2149-06-06. Use a Date32 placeholder: {at:Date32}.',
    ])]
    #[TestWith([
        'Nullable(Date)',
        '1960-01-01',
        'is 1960-01-01, and Date holds 1970-01-01 to 2149-06-06. Use a Date32 placeholder: {at:Date32}.',
    ])]
    #[TestWith([
        'DateTime',
        '2300-01-01',
        'is 2300-01-01 00:00:00 UTC, and DateTime holds at most 2106-02-07 06:28:15 UTC. Use a DateTime64 placeholder: {at:DateTime64(6)}.',
    ])]
    #[TestWith([
        'DateTime32',
        '1960-01-01 00:00:00',
        'is 1960-01-01 00:00:00 UTC, and DateTime holds nothing before 1970-01-01 00:00:00 UTC. Use a DateTime64 placeholder: {at:DateTime64(6)}.',
    ])]
    #[TestWith([
        "DateTime('Asia/Tokyo')",
        '1970-01-01 08:59:59',
        'is 1969-12-31 23:59:59 UTC, and DateTime holds nothing before 1970-01-01 00:00:00 UTC. Use a DateTime64 placeholder: {at:DateTime64(6)}.',
    ])]
    #[TestWith([
        'DateTime64(3)',
        '0000-06-01 00:00:00',
        'is 0000-06-01 00:00:00, and ClickHouse reads only the years 1 to 9999 for DateTime64.',
    ])]
    #[TestWith([
        "DateTime64(6, 'Asia/Tokyo')",
        '0000-12-31 23:59:59',
        'is 0000-12-31 23:59:59, and ClickHouse reads only the years 1 to 9999 for DateTime64.',
    ])]
    #[TestWith(['Date', 'tomorrow', 'is "tomorrow", and'])]
    #[TestWith(['Date32', '2024-02-30', 'is "2024-02-30", and'])]
    #[TestWith(['DateTime', '2024-02-30 10:00:00', 'is "2024-02-30 10:00:00", and'])]
    #[TestWith(['DateTime', '1784111696', 'is "1784111696", and'])]
    #[TestWith(['DateTime64(6)', '2026-07-15 10:00 oclock', 'is "2026-07-15 10:00 oclock", and'])]
    #[TestWith(['Date', '', 'is "", and'])]
    #[TestWith(['Date', ' 2026-07-15', 'is " 2026-07-15", and'])]
    public function test_a_date_text_that_the_placeholder_cannot_hold(
        string $type,
        string $value,
        string $message,
    ): void {
        $text = new ParameterText('SELECT {at:' . $type . '}');

        if (str_ends_with($message, ', and')) {
            $message .= " its placeholder has the type {$type}. Use a DateTimeInterface, or a text that starts with a date of the form 2026-07-15.";
        }

        foreach ([$value, [[null], [$value]]] as $parameter) {
            try {
                $text->of('at', $parameter);
                static::fail('The text was accepted.');
            } catch (InvalidArgumentException $exception) {
                static::assertSame('Parameter "at" ' . $message, $exception->getMessage());
            }
        }
    }

    public function test_a_date_text_has_to_fit_all_placeholders_of_its_name(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Parameter "at" is 2300-01-01, and Date holds');

        new ParameterText('SELECT {at:String}, {at:Date32}, {at:Date}')->of('at', '2300-01-01');
    }

    #[TestWith(['SELECT 1'])]
    #[TestWith(["SELECT '{at:DateTime}'"])]
    #[TestWith(['SELECT {other:DateTime}'])]
    public function test_a_date_without_a_placeholder(string $sql): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'Parameter "at" is a date, and the query has no placeholder for it. Add one, for example {at:DateTime64(6)}.',
            ),
        );

        new ParameterText($sql)->of('at', new DateTimeImmutable('2026-01-01'));
    }

    public function test_a_date_for_two_placeholders_with_different_texts(): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'Parameter "at" is a date, and its placeholders have the types DateTime, Date, which need different texts. Use one type for all of them, or one parameter for each type.',
            ),
        );

        new ParameterText('SELECT {at:DateTime}, {at:Date}')->of('at', new DateTimeImmutable('2026-01-01'));
    }

    public function test_an_array_with_keys_has_no_text(): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'Parameter "m" is an array with keys, and a parameter holds only a list. Pass array_values(), or write the keys and the values as two list parameters.',
            ),
        );

        new ParameterText('SELECT {m:Array(UInt8)}')->of('m', ['a' => 1]);
    }

    #[TestWith(['Array(Map(String, Int64))', [['a' => 1], []], "[{'a':1},{}]"])]
    #[TestWith(['Array(Tuple(a Int64, b Nullable(String)))', [['a' => 1, 'b' => null]], '[(1,NULL)]'])]
    #[TestWith(['Map(String, Array(UInt8))', ['a' => [1]], "{'a':[1]}"])]
    #[TestWith(['Array( LowCardinality( String ) )', ['1'], "['1']"])]
    #[TestWith(['SimpleAggregateFunction(max, UInt8)', 255, '255'])]
    #[TestWith(['SimpleAggregateFunction(groupArrayArray, Array(UInt8))', [255], '[255]'])]
    public function test_a_container_for_a_placeholder(string $type, mixed $value, string $text): void
    {
        static::assertSame($text, new ParameterText('SELECT {x:' . $type . '}')->of('x', $value));
    }

    #[TestWith(['SimpleAggregateFunction(max, UInt8)', 300, '"x" is 300, and UInt8 holds 0 to 255.'])]
    #[TestWith(['Array(SimpleAggregateFunction(max, UInt8))', [300], '"x" is 300, and UInt8 holds 0 to 255.'])]
    #[TestWith(['Array(Map(String, UInt8))', [['a' => 300]], '"x" is 300, and UInt8 holds 0 to 255.'])]
    #[TestWith(['Array(Int64)', [null], '"x" has a NULL, and Int64 holds no NULL.'])]
    public function test_a_value_that_the_server_would_change(string $type, mixed $value, string $message): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Parameter ' . $message);

        new ParameterText('SELECT {x:' . $type . '}')->of('x', $value);
    }

    #[TestWith([new stdClass(), 'stdClass'])]
    #[TestWith([[new stdClass()], 'stdClass'])]
    public function test_a_value_without_a_text(mixed $value, string $type): void
    {
        $this->expectExceptionObject(new InvalidArgumentException(
            'Parameter "x" has a value of type '
            . $type
            . ', which has no text in ClickHouse. Use null, bool, int, float, string, DateTimeInterface, BackedEnum, Stringable or a list of them.',
        ));

        new ParameterText('SELECT {x:String}')->of('x', $value);
    }

    public static function typed_values(): Generator
    {
        $instant = new DateTimeImmutable('2026-07-15 10:34:56.123456 UTC');

        yield 'String' => ['String', "it's\t\\", "it's\\t\\\\"];
        yield 'NULL' => ['Nullable(String)', null, '\N'];
        yield 'NULL of LowCardinality' => ['LowCardinality(Nullable(String))', null, '\N'];
        yield 'aggregate' => ['SimpleAggregateFunction(max, UInt8)', 255, '255'];
        yield 'aggregate with NULL' => ['SimpleAggregateFunction(any, Nullable(UInt8))', null, '\N'];
        yield 'Date' => ['Date', $instant, '2026-07-15'];

        foreach ([
            'text' => ['String', "it's\t\\", "'it\\'s\\t\\\\'"],
            'text NULL' => ['Nullable(String)', 'NULL', "'NULL'"],
            'LowCardinality' => ['LowCardinality(Nullable(String))', 'a', "'a'"],
            'NULL' => ['Nullable(Int64)', null, 'NULL'],
            'enum' => ["Enum8('a, )' = 1, 'b' = 2)", 'a, )', "'a, )'"],
            'uuid' => ['UUID', '61f0c404-5cb3-11e7-907b-a6006ad3dba0', "'61f0c404-5cb3-11e7-907b-a6006ad3dba0'"],
            'bool' => ['Bool', true, '1'],
            'integer' => ['Int64', PHP_INT_MIN, '-9223372036854775808'],
            'numeric string' => ['UInt64', '18446744073709551615', '18446744073709551615'],
            'decimal' => ['Decimal(38, 10)', '1.5000000001', '1.5000000001'],
            'nullable decimal' => ['Nullable(Decimal(18, 2))', '1.230', '1.230'],
            'float' => ['Float64', 0.1, '0.1'],
            'nan' => ['Float64', NAN, 'nan'],
            'date' => ['Date', $instant, "'2026-07-15'"],
            'date text' => ['Date32', '1850-01-02', "'1850-01-02'"],
            'datetime' => ["DateTime64(6, 'Europe/Warsaw')", $instant, "'1784111696.123456'"],
            'aggregate' => ['SimpleAggregateFunction(max, UInt8)', 255, '255'],
        ] as $case => [$type, $value, $text]) {
            yield "Array of {$case}" => ["Array({$type})", [$value, $value], "[{$text},{$text}]"];
            yield "Map of {$case}" => ["Map(String, {$type})", ["k'" => $value], "{'k\\'':{$text}}"];
            yield "Tuple of {$case}" => ["Tuple(a {$type})", ['a' => $value], "({$text})"];
            yield "Array in Map of {$case}" => ["Map(String, Array({$type}))", ['k' => [$value]], "{'k':[{$text}]}"];
            yield "Map in Array of {$case}" => ["Array(Map(String, {$type}))", [['k' => $value]], "[{'k':{$text}}]"];
            yield "Array in Tuple of {$case}" => ["Tuple(Array({$type}))", [[$value]], "([{$text}])"];
            yield "Tuple in Array of {$case}" => ["Array(Tuple(a {$type}))", [['a' => $value]], "[({$text})]"];
        }

        yield 'numbers and booleans for String' => [
            'Array(String)',
            [5, true, false, 1.5, 'a'],
            "['5','true','false','1.5','a']",
        ];
        yield 'date for String' => [
            'Array(Nullable(String))',
            [new DateTimeImmutable('2026-01-02 03:04:05.123456+02:00'), null],
            "['2026-01-02T01:04:05.123456+00:00',NULL]",
        ];
        yield 'number for FixedString' => ['Array(FixedString(3))', [5, true], "['5','true']"];
        yield 'String in a Map and in a Tuple' => [
            'Tuple(String, Map(String, String))',
            [5, ['k' => false]],
            "('5',{'k':'false'})",
        ];
        yield 'boolean for Bool' => ['Array(Bool)', [true, false], '[1,0]'];
        yield 'number of an Enum8 element' => [
            "Array(Enum8('one' = 1, 'two' = 2, 'three' = 3))",
            [3, 'one'],
            "['three','one']",
        ];
        yield 'number of an Enum16 element with a comma in its name' => [
            "Map(String, Nullable(Enum16('a,b' = -1, 'c' = 2)))",
            ['k' => -1, 'l' => null],
            "{'k':'a,b','l':NULL}",
        ];
        yield 'empty Array' => ['Array(String)', [], '[]'];
        yield 'empty Map' => ['Map(String, String)', [], '{}'];
        yield 'number as a text key' => ['Map(String, UInt8)', [1 => 2], "{'1':2}"];
        yield 'number as a key' => ['Map(UInt8, String)', [1 => 'a', 2 => 'b'], "{1:'a',2:'b'}"];
        yield 'date as a key' => ['Map(Date, UInt8)', ['2026-07-15' => 1], "{'2026-07-15':1}"];
        yield 'Tuple by its names' => [
            'Tuple(a Int64, `b, \`c` Nullable(String), d Decimal(18, 2))',
            ['d' => '1.5', 'b, `c' => null, 'a' => 1],
            '(1,NULL,1.5)',
        ];
        yield 'Tuple with names by position' => ['Tuple(a UInt8, b String)', [1, 'x'], "(1,'x')"];
        yield 'Array of Tuple with names by position' => [
            'Array(Tuple(a UInt8, b String))',
            [[1, 'x'], [2, 'y']],
            "[(1,'x'),(2,'y')]",
        ];
        yield 'Tuple without names' => ['Tuple(Int64, Decimal(18, 2))', [1, '1.5'], '(1,1.5)'];
        yield 'nullable Tuple' => ['Nullable(Tuple(a Int64))', ['a' => 1], '(1)'];
    }

    #[DataProvider('typed_values')]
    public function test_a_value_of_a_type(string $type, mixed $value, string $text): void
    {
        static::assertSame($text, new ParameterText('')->ofType('the column', $type, $value));
    }

    public static function refused_typed_values(): Generator
    {
        $null = '"c" has a NULL, and Int64 holds no NULL. ClickHouse stores the default value in its place. Remove the NULL, or use Nullable(Int64).';

        yield 'aggregate' => ['SimpleAggregateFunction(max, UInt8)', 300, '"c" is 300, and UInt8 holds 0 to 255.'];
        yield 'NULL' => ['Int64', null, $null];

        foreach ([
            ['UInt8', 300, '"c" is 300, and UInt8 holds 0 to 255.'],
            ['Nullable(UInt8)', '300', '"c" is 300, and UInt8 holds 0 to 255.'],
            ['Decimal(18, 2)', '1.239', '"c" is 1.239, and Decimal(18, 2) holds 2 digits'],
            ['Date', new DateTimeImmutable('2300-01-01 UTC'), '"c" is 2300-01-01, and Date holds'],
            ['Date', '2300-01-01', '"c" is 2300-01-01, and Date holds'],
            ['UUID', new DateTimeImmutable('2026-01-01'), '"c" is a date, and its placeholder has the type UUID.'],
            [
                "Enum8('one' = 1, 'two' = 2)",
                5,
                "\"c\" is 5, and Enum8('one' = 1, 'two' = 2) has no element with this number. Its elements: 'one' = 1, 'two' = 2.",
            ],
            ['Int64', null, $null],
            ['Int64', new stdClass(), '"c" has a value of type stdClass'],
            ['Int64', [1], '"c" has a value of type array, and the type Int64 does not hold it.'],
            ['Array(Int64)', 1, '"c" has a value of type int, and the type Array(Int64) does not hold it.'],
            ['Array(Int64)', ['a' => 1], '"c" is an array with keys'],
        ] as [$type, $value, $message]) {
            $case = $type . ' ' . get_debug_type($value);

            yield "Array of {$case}" => ["Array({$type})", [$value], $message];
            yield "Map of {$case}" => ["Map(String, {$type})", ['k' => $value], $message];
            yield "Tuple of {$case}" => ["Tuple(a {$type})", ['a' => $value], $message];
            yield "Array in Map of {$case}" => ["Map(String, Array({$type}))", ['k' => [$value]], $message];
            yield "Array in Tuple of {$case}" => ["Tuple(a Array({$type}))", ['a' => [$value]], $message];
        }

        yield 'key' => ['Map(UInt8, String)', [300 => 'a'], '"c" is 300, and UInt8 holds 0 to 255.'];
        yield 'missing field' => [
            'Tuple(a Int64, b Int64)',
            ['a' => 1],
            '"c" has the fields a, and the type Tuple(a Int64, b Int64) needs a, b.',
        ];
        yield 'list with a missing field' => [
            'Tuple(a UInt8, b String)',
            [1],
            '"c" has the fields 0, and the type Tuple(a UInt8, b String) needs a, b.',
        ];
        yield 'list with one field too many' => [
            'Tuple(a UInt8, b String)',
            [1, 'x', 2],
            '"c" has the fields 0, 1, 2, and the type Tuple(a UInt8, b String) needs a, b.',
        ];
        yield 'unknown field' => [
            'Tuple(a Int64)',
            ['a' => 1, 'x' => 1],
            '"c" has the fields a, x, and the type Tuple(a Int64) needs a.',
        ];
    }

    #[DataProvider('refused_typed_values')]
    public function test_a_value_that_the_type_cannot_hold(string $type, mixed $value, string $message): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Parameter ' . $message);

        new ParameterText('')->ofType('c', $type, $value);
    }

    #[TestWith(['Nullable(UInt64)', null, null])]
    #[TestWith(['UInt64', 5, '5'])]
    #[TestWith(['Bool', true, '1'])]
    #[TestWith(['Float64', 1.5, '1.5'])]
    #[TestWith(['String', "a\tb\nc\\d'e\0f", "a\tb\nc\\d'e\0f"])]
    #[TestWith(['String', 'a\tb', 'a\tb'])]
    #[TestWith(['String', true, 'true'])]
    #[TestWith(['Nullable(FixedString(5))', false, 'false'])]
    #[TestWith(['Bool', true, '1'])]
    #[TestWith(['UInt8', true, '1'])]
    #[TestWith(['Array(String)', [true, 5], ['true', '5']])]
    #[TestWith(['Array(UInt64)', [1, 2], ['1', '2']])]
    #[TestWith(['Array(Nullable(String))', ['a', "b'c\t", null], ['a', "b'c\t", null]])]
    #[TestWith(['Array(Array(UInt8))', [[1], [2, 3]], [['1'], ['2', '3']]])]
    #[TestWith(['Map(String, String)', ['k' => "it's a\\b\tc"], "{'k':'it''s a\\b\tc'}"])]
    #[TestWith(['Map(String, UInt8)', ['k' => 1], "{'k':1}"])]
    #[TestWith(['Tuple(UInt8, String)', [1, "x'y"], "(1,'x''y')"])]
    #[TestWith(['Array(Tuple(UInt8, String))', [[1, 'x']], "[(1,'x')]"])]
    #[TestWith(["Array(Enum8('a' = 1, 'b, }' = 2))", ['b, }', "it's"], "['b, }','it''s']"])]
    #[TestWith(['Array(SimpleAggregateFunction(max, UInt32))', [7, 8], '[7,8]'])]
    public function test_native_form_of_a_value(string $type, mixed $value, mixed $native): void
    {
        static::assertSame($native, new ParameterText("SELECT {c:{$type}}")->nativeOf('c', $value));
    }

    #[TestWith(['String'])]
    #[TestWith(['LowCardinality(FixedString(40))'])]
    public function test_a_date_for_a_text_type_is_its_utc_text_in_every_form(string $type): void
    {
        $date = new DateTimeImmutable('2026-01-02 03:04:05.123456+02:00');
        $text = '2026-01-02T01:04:05.123456+00:00';

        static::assertSame($text, new ParameterText("SELECT {c:{$type}}")->of('c', $date));
        static::assertSame($text, new ParameterText('')->ofType('c', $type, $date));
        static::assertSame($text, new ParameterText("SELECT {c:{$type}}")->nativeOf('c', $date));
        static::assertSame([$text], new ParameterText("SELECT {c:Array({$type})}")->nativeOf('c', [$date]));
    }

    public function test_native_form_of_a_list_without_a_placeholder_type(): void
    {
        static::assertSame(['1', 'a', null, ['2']], new ParameterText('')->nativeOf('c', [1, 'a', null, [2]]));
    }

    #[TestWith(['UInt8', 300, '"c" is 300, and UInt8 holds 0 to 255.'])]
    #[TestWith(['Array(UInt8)', [300], '"c" is 300, and UInt8 holds 0 to 255.'])]
    #[TestWith(['Map(UInt8, String)', [300 => 'a'], '"c" is 300, and UInt8 holds 0 to 255.'])]
    #[TestWith(['Array(String)', [null], '"c" has a NULL, and String holds no NULL.'])]
    public function test_native_form_shares_the_refusals(string $type, mixed $value, string $message): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Parameter ' . $message);

        new ParameterText("SELECT {c:{$type}}")->nativeOf('c', $value);
    }
}
