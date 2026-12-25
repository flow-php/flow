<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Client;

use Flow\ClickHouse\Client\ParameterText;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Integration\ClickHouseTestCase;
use ReflectionClassConstant;

use function array_column;
use function Flow\ClickHouse\DSL\clickhouse_curl_options;
use function Flow\ClickHouse\DSL\clickhouse_curl_transport;
use function iterator_to_array;
use function str_repeat;

final class CurlTransportTest extends ClickHouseTestCase
{
    public function test_a_string_that_is_not_utf8(): void
    {
        $rows = $this->transport->stream("SELECT arrayJoin(['a', unhex('FF')]) AS v")->rows;

        static::assertSame(['v' => 'a'], $rows->current());

        try {
            $rows->next();
            static::fail('The string was accepted.');
        } catch (QueryException $exception) {
            static::assertStringStartsWith(
                'Row 2 has a String that is not UTF-8. Select it as hex(<column>).',
                $exception->getMessage(),
            );
            static::assertNotNull($exception->queryId);
        }
    }

    public function test_a_column_name_that_is_not_utf8(): void
    {
        try {
            $this->transport->stream("SELECT 1 AS `a\xFF`");
            static::fail('The column name was accepted.');
        } catch (QueryException $exception) {
            static::assertStringStartsWith(
                'The result has a column name that is not UTF-8. Give the column a name with AS.',
                $exception->getMessage(),
            );
            static::assertNotNull($exception->queryId);
        }
    }

    public function test_compressed_response(): void
    {
        static::assertCount(
            1000,
            iterator_to_array(clickhouse_curl_transport(
                $this->transport->parameters(),
                clickhouse_curl_options()->withCompression(),
            )->stream('SELECT number FROM numbers(1000)')->rows),
        );
    }

    public function test_an_empty_map_of_a_simple_aggregate_function_column_is_stored(): void
    {
        $this->createTable('curl_empty_map', 'id UInt8, m SimpleAggregateFunction(anyLast, Map(String, Int64))');
        $transport = $this->transport('curl');

        $transport->insert('curl_empty_map', ['id', 'm'], [[1, []], [2, ['a' => 1]]]);

        static::assertSame(
            [['id' => 1, 'n' => 0], ['id' => 2, 'n' => 1]],
            iterator_to_array(
                $transport->stream('SELECT id, toUInt8(length(mapKeys(m))) AS n FROM curl_empty_map ORDER BY id')->rows,
                false,
            ),
        );
    }

    public function test_nan_and_infinite_are_written_as_text(): void
    {
        $this->createTable('curl_not_finite', 'id UInt8, ratio Float64');
        $this->transport->insert('curl_not_finite', ['id', 'ratio'], [[1, 'nan'], [2, 'inf'], [3, '-inf']]);

        static::assertSame(
            [['v' => 'nan'], ['v' => 'inf'], ['v' => '-inf']],
            iterator_to_array(
                $this->transport->stream('SELECT toString(ratio) AS v FROM curl_not_finite ORDER BY id')->rows,
                false,
            ),
        );
    }

    public function test_a_bool_inside_an_array_of_whole_numbers_is_refused(): void
    {
        $this->createTable('curl_bool_in_array', 'ids Array(Int64)');

        try {
            $this->transport->insert('curl_bool_in_array', ['ids'], [[[true]]]);
            static::fail('The bool was accepted.');
        } catch (QueryException $exception) {
            static::assertSame(6, $exception->getCode());
            static::assertStringContainsString("Cannot parse string 'true' as Int64", $exception->getMessage());
        }
    }

    public function test_a_bool_in_a_whole_number_element_of_a_tuple_is_refused(): void
    {
        $this->createTable('curl_bool_in_tuple', 'pair Tuple(a Int64, b String)');
        $this->transport->insert('curl_bool_in_tuple', ['pair'], [[['a' => 1, 'b' => 'x']]]);

        try {
            $this->transport->insert('curl_bool_in_tuple', ['pair'], [[['a' => true, 'b' => 'x']]]);
            static::fail('The bool was accepted.');
        } catch (QueryException $exception) {
            static::assertSame(6, $exception->getCode());
            static::assertStringContainsString("Cannot parse string 'true' as Int64", $exception->getMessage());
        }
    }

    public function test_own_format(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('The query sets its own output format (Native).');

        $this->transport->stream('SELECT 1 FORMAT Native');
    }

    public function test_the_aliases_of_types_are_those_of_the_server(): void
    {
        static::assertEquals(
            array_column(
                iterator_to_array($this->transport->stream(
                    "SELECT upper(name) AS alias, alias_to FROM system.data_type_families WHERE alias_to != ''",
                )->rows),
                'alias_to',
                'alias',
            ),
            new ReflectionClassConstant(ParameterText::class, 'TYPE_ALIASES')->getValue(),
        );
    }

    public function test_the_largest_parameter_that_needs_encoding(): void
    {
        static::assertSame(
            [['n' => '43690']],
            iterator_to_array($this->transport->stream('SELECT length({v:String}) AS n', ['v' => str_repeat(
                '"',
                43_690,
            )])->rows),
        );
    }

    public function test_timeout(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('did not finish within 50 ms: curl error 28');

        clickhouse_curl_transport($this->transport->parameters(), clickhouse_curl_options()->withTimeout(50))->stream(
            'SELECT sleep(0.2)',
        );
    }

    public function test_tls_to_a_port_without_tls(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains('Cannot connect to ClickHouse at https://');

        clickhouse_curl_transport($this->transport->parameters()->withSecure())->execute('SELECT 1');
    }

    public function test_wrong_password(): void
    {
        $this->expectException(QueryException::class);
        $this->expectExceptionCode(516);

        clickhouse_curl_transport($this->transport->parameters()->withPassword('secret-password'))->execute('SELECT 1');
    }
}
