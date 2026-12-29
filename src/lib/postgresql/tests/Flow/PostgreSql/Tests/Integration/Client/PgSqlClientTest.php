<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Integration\Client;

use DateInterval;
use DateTimeImmutable;
use Flow\PostgreSql\Client\Exception\ConnectionException;
use Flow\PostgreSql\Client\Exception\NoResultException;
use Flow\PostgreSql\Client\Exception\QueryException;
use Flow\PostgreSql\Client\Exception\TooManyRowsException;
use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\TypedValue;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnDefinition;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnType;
use Flow\PostgreSql\Tests\Fixtures\Converter\Mood;
use Flow\PostgreSql\Tests\Integration\PostgreSqlTestCase;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\PostgreSql\DSL\asc;
use function Flow\PostgreSql\DSL\binary_expr;
use function Flow\PostgreSql\DSL\cast;
use function Flow\PostgreSql\DSL\col;
use function Flow\PostgreSql\DSL\column;
use function Flow\PostgreSql\DSL\column_type_boolean;
use function Flow\PostgreSql\DSL\column_type_double_precision;
use function Flow\PostgreSql\DSL\column_type_integer;
use function Flow\PostgreSql\DSL\column_type_text;
use function Flow\PostgreSql\DSL\constructor_mapper;
use function Flow\PostgreSql\DSL\converted_parameters;
use function Flow\PostgreSql\DSL\copy;
use function Flow\PostgreSql\DSL\create;
use function Flow\PostgreSql\DSL\delete;
use function Flow\PostgreSql\DSL\func;
use function Flow\PostgreSql\DSL\gt;
use function Flow\PostgreSql\DSL\insert;
use function Flow\PostgreSql\DSL\is_true;
use function Flow\PostgreSql\DSL\literal;
use function Flow\PostgreSql\DSL\param;
use function Flow\PostgreSql\DSL\row_expr;
use function Flow\PostgreSql\DSL\select;
use function Flow\PostgreSql\DSL\star;
use function Flow\PostgreSql\DSL\table;
use function Flow\PostgreSql\DSL\values_table;

final class PgSqlClientTest extends PostgreSqlTestCase
{
    public function test_close_disconnects(): void
    {
        $this->pgsqlContext()->client()->close();

        static::assertFalse($this->pgsqlContext()->client()->isConnected());
    }

    public function test_execute_returns_affected_rows(): void
    {
        $this
            ->pgsqlContext()
            ->client()
            ->execute(
                create()->temporaryTable('test_execute')->column(ColumnDefinition::create('id', ColumnType::integer())),
            );
        $this
            ->pgsqlContext()
            ->client()
            ->execute(
                insert()
                    ->into('test_execute')
                    ->columns('id')
                    ->values(literal(1))
                    ->values(literal(2))
                    ->values(literal(3)),
            );

        $affected = $this
            ->pgsqlContext()
            ->client()
            ->execute(delete()->from('test_execute')->where(gt(col('id'), literal(1))));

        static::assertSame(2, $affected);
    }

    public function test_execute_sends_converted_parameters_as_they_are(): void
    {
        $client = $this->pgsqlContext()->client();
        $client->execute(
            create()
                ->temporaryTable('test_execute_converted')
                ->column(ColumnDefinition::create('id', ColumnType::integer()))
                ->column(ColumnDefinition::create('active', ColumnType::boolean())),
        );

        $affected = $client->execute(
            insert()
                ->into('test_execute_converted')
                ->columns('id', 'active')
                ->values(param(1), param(2))
                ->values(param(3), param(4)),
            converted_parameters(['1', 't', '2', null]),
        );

        static::assertSame(2, $affected);
        static::assertSame(
            [['id' => 1, 'active' => true], ['id' => 2, 'active' => null]],
            $client->fetchAll(select(star())->from(table('test_execute_converted'))->orderBy(asc(col('id')))),
        );
    }

    public function test_fetch_all_into_maps_to_objects(): void
    {
        $users = $this
            ->pgsqlContext()
            ->client()
            ->fetchAllInto(
                constructor_mapper(TestUser::class),
                select(star())
                    ->from(values_table(
                        row_expr([literal(1), literal('Alice'), literal('alice@example.com')]),
                        row_expr([literal(2), literal('Bob'), literal('bob@example.com')]),
                    )->as('t', ['id', 'name', 'email'])),
            );

        static::assertCount(2, $users);
        static::assertInstanceOf(TestUser::class, $users[0]);
        static::assertSame('Alice', $users[0]->name);
        static::assertInstanceOf(TestUser::class, $users[1]);
        static::assertSame('Bob', $users[1]->name);
    }

    public function test_fetch_all_of_copy_to_stdout_throws_copy_not_supported(): void
    {
        $client = $this->pgsqlContext()->client();
        $client->execute(
            create()->temporaryTable('copy_source')->column(ColumnDefinition::create('id', ColumnType::integer())),
        );

        try {
            $client->fetchAll(copy()->to('copy_source')->stdout());

            static::fail('a COPY statement must fail fetchAll()');
        } catch (QueryException $e) {
            static::assertSame(
                'COPY ... TO STDOUT and COPY ... FROM STDIN are not supported by this client: "COPY copy_source TO STDOUT". Use pg_copy_to() or pg_copy_from() instead.',
                $e->getMessage(),
            );
        }

        static::assertSame(7, $client->fetchScalarInt(select(literal(7))));
    }

    public function test_fetch_all_returns_all_rows(): void
    {
        $rows = $this
            ->pgsqlContext()
            ->client()
            ->fetchAll(select(func('generate_series', [literal(1), literal(3)])->as('num')));

        static::assertCount(3, $rows);
        static::assertSame(1, $rows[0]['num']);
        static::assertSame(2, $rows[1]['num']);
        static::assertSame(3, $rows[2]['num']);
    }

    public function test_fetch_all_returns_empty_array_when_no_rows(): void
    {
        $rows = $this
            ->pgsqlContext()
            ->client()
            ->fetchAll(select(literal(1))->where(is_true(literal(false))));

        static::assertSame([], $rows);
    }

    public function test_fetch_into_maps_to_object(): void
    {
        $user = $this
            ->pgsqlContext()
            ->client()
            ->fetchInto(
                constructor_mapper(TestUser::class),
                select(literal(1)->as('id'), param(1)->as('name'), param(2)->as('email')),
                ['John Doe', 'john@example.com'],
            );

        static::assertInstanceOf(TestUser::class, $user);
        static::assertSame(1, $user->id);
        static::assertSame('John Doe', $user->name);
        static::assertSame('john@example.com', $user->email);
    }

    public function test_fetch_into_returns_null_when_no_rows(): void
    {
        $user = $this
            ->pgsqlContext()
            ->client()
            ->fetchInto(
                constructor_mapper(TestUser::class),
                select(literal(1)->as('id'), param(1)->as('name'), param(2)->as('email'))->where(is_true(literal(
                    false,
                ))),
                ['John', 'john@example.com'],
            );

        static::assertNull($user);
    }

    public function test_fetch_one_into_maps_to_object(): void
    {
        $user = $this
            ->pgsqlContext()
            ->client()
            ->fetchOneInto(
                constructor_mapper(TestUser::class),
                select(literal(1)->as('id'), param(1)->as('name'), param(2)->as('email')),
                ['Jane Doe', 'jane@example.com'],
            );

        static::assertInstanceOf(TestUser::class, $user);
        static::assertSame('Jane Doe', $user->name);
    }

    public function test_fetch_one_into_returns_null_when_no_rows(): void
    {
        $user = $this
            ->pgsqlContext()
            ->client()
            ->fetchOneInto(
                constructor_mapper(TestUser::class),
                select(literal(1)->as('id'), param(1)->as('name'), param(2)->as('email'))->where(is_true(literal(
                    false,
                ))),
                ['Jane Doe', 'jane@example.com'],
            );

        static::assertNull($user);
    }

    public function test_fetch_one_returns_null_when_no_rows(): void
    {
        $row = $this
            ->pgsqlContext()
            ->client()
            ->fetchOne(select(literal(1))->where(is_true(literal(false))));

        static::assertNull($row);
    }

    public function test_fetch_one_returns_single_row(): void
    {
        $row = $this
            ->pgsqlContext()
            ->client()
            ->fetchOne(select(literal(42)->as('value')));

        static::assertNotNull($row);
        static::assertSame(42, $row['value']);
    }

    public function test_fetch_one_throws_when_multiple_rows(): void
    {
        $this->expectException(TooManyRowsException::class);
        $this->expectExceptionMessageIsOrContains('Expected at most one row, but 3 were returned');

        $this
            ->pgsqlContext()
            ->client()
            ->fetchOne(select(func('generate_series', [literal(1), literal(3)])));
    }

    public function test_fetch_returns_null_when_no_rows(): void
    {
        $row = $this
            ->pgsqlContext()
            ->client()
            ->fetch(select(literal(1))->where(is_true(literal(false))));

        static::assertNull($row);
    }

    public function test_fetch_returns_single_row(): void
    {
        $row = $this
            ->pgsqlContext()
            ->client()
            ->fetch(select(literal(1)->as('id'), param(1)->as('name')), ['Alice']);

        static::assertIsArray($row);
        static::assertSame(1, $row['id']);
        static::assertSame('Alice', $row['name']);
    }

    public function test_fetch_scalar_bool_returns_boolean(): void
    {
        $value = $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarBool(select(literal(true)));

        static::assertTrue($value);

        $value = $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarBool(select(literal(false)));

        static::assertFalse($value);
    }

    public function test_fetch_scalar_reads_the_first_column_when_names_repeat(): void
    {
        static::assertSame(
            1,
            $this
                ->pgsqlContext()
                ->client()
                ->fetchScalar(select(
                    cast(literal(1), column_type_integer())->as('a'),
                    cast(literal('x'), column_type_text())->as('a'),
                )),
        );
    }

    /**
     * @return Generator<string, array{mixed, string}>
     */
    public static function provide_plain_parameters(): Generator
    {
        yield 'true' => [true, 't'];
        yield 'false' => [false, 'f'];
        yield 'integer' => [5, '5'];
        yield 'float' => [1.5, '1.5'];
        yield 'string' => ['x', 'x'];
        yield 'datetime' => [new DateTimeImmutable('2026-01-02 03:04:05+00:00'), '2026-01-02 03:04:05.000000'];
        yield 'interval' => [new DateInterval('PT3H4M5S'), '03:04:05'];
        yield 'enum' => [Mood::HAPPY, 'happy'];
    }

    #[DataProvider('provide_plain_parameters')]
    public function test_a_plain_parameter_is_written_as_the_text_of_its_natural_type(mixed $value, string $text): void
    {
        static::assertSame($text, $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarString(select(cast(param(1), column_type_text())), [$value]));
    }

    public function test_a_plain_false_is_a_boolean_in_the_database(): void
    {
        static::assertFalse(
            $this
                ->pgsqlContext()
                ->client()
                ->fetchScalarBool(select(cast(param(1), column_type_boolean())), [false]),
        );
    }

    public function test_an_array_literal_is_written_and_read(): void
    {
        $client = $this->pgsqlContext()->client();
        $client->execute(
            create()
                ->temporaryTable('flow_array_literal')
                ->column(column('ids', ColumnType::array(column_type_integer()))),
        );
        $client->execute(insert()->into('flow_array_literal')->columns('ids')->values(param(1)), [new TypedValue(
            '{1,2}',
            ValueType::INT4_ARRAY,
        )]);

        static::assertSame([['ids' => [1, 2]]], $client->fetchAll(select(star())->from(table('flow_array_literal'))));
    }

    public function test_a_plain_array_parameter_is_refused(): void
    {
        $this->expectExceptionObject(ValueConversionException::ambiguousArrayType());

        $this
            ->pgsqlContext()
            ->client()
            ->fetchScalar(select(cast(param(1), column_type_text())), [[1]]);
    }

    public function test_fetch_scalar_float_returns_float(): void
    {
        $value = $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarFloat(select(cast(literal(3.14), column_type_double_precision())));

        static::assertSame(3.14, $value);
    }

    public function test_fetch_scalar_int_returns_integer(): void
    {
        $value = $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarInt(select(literal(42)));

        static::assertSame(42, $value);
    }

    public function test_fetch_scalar_returns_null_when_no_rows(): void
    {
        static::assertNull(
            $this
                ->pgsqlContext()
                ->client()
                ->fetchScalar(select(literal(1))->where(is_true(literal(false)))),
        );
    }

    public function test_fetch_scalar_returns_single_value(): void
    {
        static::assertSame(42, $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarInt(
                select(binary_expr(cast(param(1), column_type_integer()), '+', cast(param(2), column_type_integer()))),
                ['10', '32'],
            ));
    }

    public function test_fetch_scalar_string_returns_string(): void
    {
        $value = $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarString(select(literal('hello world')));

        static::assertSame('hello world', $value);
    }

    public function test_fetch_single_into_maps_to_object(): void
    {
        $user = $this
            ->pgsqlContext()
            ->client()
            ->fetchSingleInto(
                constructor_mapper(TestUser::class),
                select(literal(1)->as('id'), param(1)->as('name'), param(2)->as('email')),
                ['Jane Doe', 'jane@example.com'],
            );

        static::assertInstanceOf(TestUser::class, $user);
        static::assertSame('Jane Doe', $user->name);
    }

    public function test_fetch_single_into_throws_when_no_rows(): void
    {
        $this->expectException(NoResultException::class);
        $this->expectExceptionMessageIsOrContains('Expected at least one row, but none were returned');

        $this
            ->pgsqlContext()
            ->client()
            ->fetchSingleInto(
                constructor_mapper(TestUser::class),
                select(literal(1)->as('id'), param(1)->as('name'), param(2)->as('email'))->where(is_true(literal(
                    false,
                ))),
                ['Jane Doe', 'jane@example.com'],
            );
    }

    public function test_fetch_single_returns_exactly_one_row(): void
    {
        $row = $this
            ->pgsqlContext()
            ->client()
            ->fetchSingle(select(literal(42)->as('value')));

        static::assertSame(42, $row['value']);
    }

    public function test_fetch_single_throws_when_multiple_rows(): void
    {
        $this->expectException(TooManyRowsException::class);
        $this->expectExceptionMessageIsOrContains('Expected at most one row, but 3 were returned');

        $this
            ->pgsqlContext()
            ->client()
            ->fetchSingle(select(func('generate_series', [literal(1), literal(3)])));
    }

    public function test_fetch_single_throws_when_no_rows(): void
    {
        $this->expectException(NoResultException::class);
        $this->expectExceptionMessageIsOrContains('Expected at least one row, but none were returned');

        $this
            ->pgsqlContext()
            ->client()
            ->fetchSingle(select(literal(1))->where(is_true(literal(false))));
    }

    public function test_is_connected(): void
    {
        static::assertTrue($this->pgsqlContext()->client()->isConnected());
    }

    public function test_last_insert_id_returns_sequence_value(): void
    {
        $this
            ->pgsqlContext()
            ->client()
            ->execute(
                create()
                    ->temporaryTable('test_last_insert_id')
                    ->column(ColumnDefinition::create('id', ColumnType::serial())->primaryKey())
                    ->column(ColumnDefinition::create('name', ColumnType::text())),
            );
        $this
            ->pgsqlContext()
            ->client()
            ->execute(insert()->into('test_last_insert_id')->columns('name')->values(literal('first')));

        $id = $this->pgsqlContext()->client()->lastInsertId('test_last_insert_id_id_seq');

        static::assertSame(1, $id);

        $this
            ->pgsqlContext()
            ->client()
            ->execute(insert()->into('test_last_insert_id')->columns('name')->values(literal('second')));
        $id = $this->pgsqlContext()->client()->lastInsertId('test_last_insert_id_id_seq');

        static::assertSame(2, $id);
    }

    public function test_last_insert_id_throws_when_sequence_not_used(): void
    {
        $this->pgsqlContext()->client()->execute(create()->temporarySequence('test_unused_seq'));

        $this->expectException(QueryException::class);
        $this->expectExceptionMessageIsOrContains(
            'Query execution failed [55000]: Object not in prerequisite state. SQL: SELECT currval($1)',
        );

        $this->pgsqlContext()->client()->lastInsertId('test_unused_seq');
    }

    public function test_stream_without_chunked_mode_throws_streaming_unavailable(): void
    {
        if (function_exists('pg_set_chunked_rows_size')) {
            static::markTestSkipped('Runs only where ext-pgsql is built against libpq older than 17.');
        }

        $this->expectExceptionObject(ConnectionException::streamingUnavailable());

        $this
            ->pgsqlContext()
            ->client()
            ->stream(select(literal(1)))
            ->current();
    }

    public function test_typed_value_forces_type(): void
    {
        $value = new TypedValue(42, ValueType::INT4);
        $row = $this
            ->pgsqlContext()
            ->client()
            ->fetchSingle(select(cast(param(1), column_type_integer())->as('val')), [$value]);

        static::assertSame(42, $row['val']);
    }
}

final readonly class TestUser
{
    public function __construct(
        public int $id,
        public string $name,
        public string $email,
    ) {}
}
