<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client\Telemetry;

use DateTimeImmutable;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Client\Telemetry\TraceableTransport;
use Flow\ClickHouse\Client\Transport;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Context\TelemetryContext;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Flow\ClickHouse\Tests\Fixtures\Priority;
use Flow\Telemetry\Context\Context;
use Flow\Telemetry\Meter\MetricType;
use Flow\Telemetry\Tracer\SpanKind;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use stdClass;

use function array_filter;
use function array_map;
use function array_slice;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function Flow\ClickHouse\DSL\clickhouse_telemetry_options;
use function iterator_to_array;
use function range;
use function serialize;
use function str_contains;
use function str_repeat;
use function str_starts_with;

use const ARRAY_FILTER_USE_KEY;
use const NAN;

/**
 * @import-type Parameter from Transport
 */
final class TraceableTransportTest extends TestCase
{
    private const array COLUMNS = [['name' => 'id', 'type' => 'UInt8']];

    private const string DURATION = 'db.client.operation.duration';

    private const string RETURNED_ROWS = 'db.client.response.returned_rows';

    private const array ROWS = [['id' => 1], ['id' => 2], ['id' => 3]];

    /**
     * @return iterable<string, array{string, string}>
     */
    public static function operations(): iterable
    {
        yield 'lower case' => ['select 1', 'SELECT'];
        yield 'line break' => ["\n  ALTER TABLE a DELETE WHERE 1", 'ALTER'];
        yield 'line comment' => ["-- INSERT\nSELECT 1", 'SELECT'];
        yield 'line comment without a space' => ["--INSERT\r\nSELECT 1", 'SELECT'];
        yield 'hash comment' => ["# INSERT\nSELECT 1", 'SELECT'];
        yield 'shebang comment' => ["#!INSERT\nSELECT 1", 'SELECT'];
        yield 'block comment' => ["/* INSERT\n * */ /**/OPTIMIZE TABLE a", 'OPTIMIZE'];
        yield 'long block comment' => ['/*' . str_repeat('* ', 100_000) . '*/ SELECT 1', 'SELECT'];
        yield 'nested block comment' => ['/* a /* b */ c */ SELECT 1', 'SELECT'];
        yield 'parenthesis' => ['(SELECT 1) UNION ALL (SELECT 2)', 'SELECT'];
        yield 'with' => ['WITH 1 AS a SELECT a', 'WITH'];
    }

    public function test_is_connected_asks_the_inner_transport_and_records_nothing(): void
    {
        $telemetry = new TelemetryContext();
        $inner = new ScriptedTransport();
        $inner->connected = false;

        static::assertFalse(
            new TraceableTransport(
                $inner,
                $telemetry->config(clickhouse_telemetry_options(logQueries: true)),
            )->isConnected(),
        );
        static::assertCount(0, $telemetry->spans());
        static::assertCount(0, $telemetry->logs());
    }

    public function test_all_signals_together(): void
    {
        $telemetry = new TelemetryContext();
        $transport = new TraceableTransport(
            new ScriptedTransport()
                ->willSummarize(new QuerySummary('id', 0, 0, 0, 0))
                ->willStream(self::COLUMNS, self::ROWS),
            $telemetry->config(clickhouse_telemetry_options(logQueries: true)),
        );
        $transport->execute('TRUNCATE TABLE users');
        iterator_to_array($transport->stream('SELECT id FROM users')->rows);

        static::assertCount(2, $telemetry->spans());
        static::assertCount(2, $telemetry->logs());
        static::assertCount(2, $telemetry->metrics(self::DURATION));
        static::assertCount(1, $telemetry->metrics(self::RETURNED_ROWS));
    }

    public function test_describe_is_only_logged(): void
    {
        $telemetry = new TelemetryContext();

        static::assertSame(
            self::COLUMNS,
            new TraceableTransport(
                new ScriptedTransport()->willDescribe(self::COLUMNS),
                $telemetry->config(clickhouse_telemetry_options(logQueries: true)),
            )->describe('SELECT id FROM users'),
        );
        static::assertSame([], $telemetry->startedSpans());
        static::assertSame([], $telemetry->metrics(self::DURATION));
        static::assertCount(1, $telemetry->logs());
        static::assertSame('Executing query', $telemetry->logs()[0]->record->body);
        static::assertSame('SELECT id FROM users', $telemetry->logs()[0]->record->attributes->get('db.query.text'));
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function test_columns_of_a_stream_reach_the_inner_transport(bool $traced): void
    {
        $inner = new ScriptedTransport()->willStream(self::COLUMNS, []);

        new TraceableTransport(
            $inner,
            new TelemetryContext()->config(clickhouse_telemetry_options(
                traceQueries: $traced,
                collectMetrics: $traced,
            )),
        )->stream('SELECT id FROM users', [], self::COLUMNS);

        static::assertSame([self::COLUMNS], $inner->streamColumns);
    }

    public function test_everything_off(): void
    {
        $telemetry = new TelemetryContext();
        $inner = new ScriptedTransport()
            ->willDescribe(self::COLUMNS)
            ->willSummarize(new QuerySummary('id', 0, 0, 0, 0))
            ->willSummarize(new QuerySummary('id', 0, 0, 1, 0))
            ->willStream(self::COLUMNS, self::ROWS);
        $transport = new TraceableTransport(
            $inner,
            $telemetry->config(clickhouse_telemetry_options(traceQueries: false, collectMetrics: false)),
        );
        $transport->describe('SELECT 1');
        $transport->execute('TRUNCATE TABLE users');
        $transport->insert('users', ['id'], [[1]]);
        $result = $transport->stream('SELECT id FROM users');

        static::assertSame(0, $inner->readRows);
        static::assertSame(self::ROWS, iterator_to_array($result->rows));
        static::assertSame(['describe', 'execute', 'insert', 'stream'], $inner->calls);
        static::assertSame([], $telemetry->startedSpans());
        static::assertSame([], $telemetry->logs());
        static::assertSame([], $telemetry->metrics(self::DURATION));
        static::assertSame([], $telemetry->metrics(self::RETURNED_ROWS));
    }

    public function test_execute(): void
    {
        $telemetry = new TelemetryContext();
        $summary = new QuerySummary('query-id', 5, 40, 0, 0);
        $inner = new ScriptedTransport(clickhouse_connection_params(
            'shop',
            'db.example',
            user: 'u',
            password: 'hidden',
        ))->willSummarize($summary);
        $parameters = ['id' => 1];

        static::assertSame($summary, new TraceableTransport($inner, $telemetry->config())->execute(
            'ALTER TABLE users DELETE WHERE id = {id:UInt8}',
            $parameters,
        ));
        static::assertSame(
            [['sql' => 'ALTER TABLE users DELETE WHERE id = {id:UInt8}', 'parameters' => $parameters]],
            $inner->queries,
        );
        static::assertCount(1, $telemetry->spans());
        static::assertSame('ALTER', $telemetry->spans()[0]->name());
        static::assertSame(SpanKind::CLIENT, $telemetry->spans()[0]->kind());
        static::assertNull($telemetry->spans()[0]->status());
        static::assertSame(
            [
                'db.system.name' => 'clickhouse',
                'db.namespace' => 'shop',
                'server.address' => 'db.example',
                'db.operation.name' => 'ALTER',
                'db.query.text' => 'ALTER TABLE users DELETE WHERE id = {id:UInt8}',
                'flow.db.query.id' => 'query-id',
            ],
            $telemetry->spans()[0]->attributes(),
        );
    }

    public function test_an_insert_without_a_known_row_count_has_no_written_rows(): void
    {
        $telemetry = new TelemetryContext();
        new TraceableTransport(
            new ScriptedTransport()->willSummarize(new QuerySummary(null, null, null, null, null)),
            $telemetry->config(),
        )->execute('INSERT INTO users SELECT number FROM numbers(3)');

        static::assertArrayNotHasKey('flow.db.response.written_rows', $telemetry->spans()[0]->attributes());
    }

    public function test_execute_of_an_insert_has_the_written_rows(): void
    {
        $telemetry = new TelemetryContext();
        new TraceableTransport(
            new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 3, 12)),
            $telemetry->config(),
        )->execute('INSERT INTO users SELECT number FROM numbers(3)');

        static::assertSame(3, $telemetry->spans()[0]->attributes()['flow.db.response.written_rows']);
        static::assertArrayNotHasKey('flow.db.query.id', $telemetry->spans()[0]->attributes());
        static::assertArrayNotHasKey('db.collection.name', $telemetry->spans()[0]->attributes());
    }

    public function test_error_of_the_server(): void
    {
        $telemetry = new TelemetryContext();
        $error = QueryException::refused(404, 'Code: 60. DB::Exception: Unknown table.', 'SELECT 1', 'query-id');
        $transport = new TraceableTransport(new ScriptedTransport()->willRefuse($error), $telemetry->config());

        try {
            $transport->execute('DROP TABLE users');
            static::fail('The error did not come out.');
        } catch (QueryException $e) {
            static::assertSame($error, $e);
        }

        static::assertCount(1, $telemetry->spans());
        static::assertTrue($telemetry->spans()[0]->status()?->isError());
        static::assertCount(1, $telemetry->spans()[0]->events());
        static::assertSame(QueryException::class, $telemetry->spans()[0]->attributes()['error.type']);
        static::assertSame('60', $telemetry->spans()[0]->attributes()['db.response.status_code']);
        static::assertSame('query-id', $telemetry->spans()[0]->attributes()['flow.db.query.id']);
        static::assertCount(1, $telemetry->metrics(self::DURATION));
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function test_error_text_is_recorded_only_with_parameters(bool $includeParameters): void
    {
        $telemetry = new TelemetryContext();
        $error = QueryException::refused(
            400,
            "Code: 6. DB::Exception: Cannot parse 'private-value'.",
            'SELECT 1',
            'id',
        );
        $transport = new TraceableTransport(
            new ScriptedTransport()->willRefuse($error),
            $telemetry->config(clickhouse_telemetry_options(logQueries: true, includeParameters: $includeParameters)),
        );

        try {
            $transport->execute('SELECT {name:UInt8}', ['name' => 'private-value']);
            static::fail('The error did not come out.');
        } catch (QueryException $e) {
            static::assertSame($error, $e);
        }

        $span = $telemetry->spans()[0];

        static::assertTrue($span->status()?->isError());
        static::assertSame($includeParameters ? $error->getMessage() : null, $span->status()?->description);
        static::assertCount(1, $span->events());
        static::assertSame('exception', $span->events()[0]->name());
        static::assertSame(QueryException::class, $span->events()[0]->attributes()['exception.type']);
        static::assertSame($includeParameters, str_contains(serialize([
            $span->normalize(),
            $telemetry->logs()[0]->record->normalize(),
        ]), 'private-value'));
        static::assertSame('6', $span->attributes()['db.response.status_code']);
        static::assertSame('id', $span->attributes()['flow.db.query.id']);
    }

    public function test_error_without_a_code_of_the_server(): void
    {
        $telemetry = new TelemetryContext();
        $transport = new TraceableTransport(
            new ScriptedTransport()->willRefuse(QueryException::cannotConnect('http://localhost:8123', 7, 'SELECT 1')),
            $telemetry->config(),
        );

        try {
            $transport->insert('users', ['id'], [[1]]);
            static::fail('The error did not come out.');
        } catch (QueryException) {
            static::assertArrayNotHasKey('db.response.status_code', $telemetry->spans()[0]->attributes());
            static::assertArrayNotHasKey('flow.db.query.id', $telemetry->spans()[0]->attributes());
        }
    }

    public function test_insert(): void
    {
        $telemetry = new TelemetryContext();
        $summary = new QuerySummary('query-id', 0, 0, 2, 8);
        $inner = new ScriptedTransport()->willSummarize($summary);

        static::assertSame($summary, new TraceableTransport(
            $inner,
            $telemetry->config(clickhouse_telemetry_options(logQueries: true, includeParameters: true)),
        )->insert('shop.users', ['id', 'name'], [[1, 'private-a'], [2, 'private-b']]));
        static::assertSame(
            [['table' => 'shop.users', 'columns' => ['id', 'name'], 'rows' => [[1, 'private-a'], [2, 'private-b']]]],
            $inner->inserts,
        );
        static::assertSame('INSERT shop.users', $telemetry->spans()[0]->name());
        static::assertSame(
            [
                'db.system.name' => 'clickhouse',
                'db.namespace' => 'default',
                'server.address' => 'localhost',
                'db.operation.name' => 'INSERT',
                'db.collection.name' => 'shop.users',
                'db.query.text' => 'INSERT INTO shop.users (id, name)',
                'flow.db.query.id' => 'query-id',
                'flow.db.response.written_rows' => 2,
            ],
            $telemetry->spans()[0]->attributes(),
        );
        static::assertStringNotContainsString('private-', serialize($telemetry->logs()[0]->record->normalize()));
        static::assertSame([], $telemetry->metrics(self::RETURNED_ROWS));
    }

    public function test_log_is_off_by_default(): void
    {
        $telemetry = new TelemetryContext();
        new TraceableTransport(
            new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 0, 0)),
            $telemetry->config(),
        )->execute('TRUNCATE TABLE users');

        static::assertSame([], $telemetry->logs());
    }

    public function test_metrics_are_off(): void
    {
        $telemetry = new TelemetryContext();
        iterator_to_array(new TraceableTransport(
            new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS),
            $telemetry->config(clickhouse_telemetry_options(collectMetrics: false)),
        )->stream('SELECT id FROM users')->rows);

        static::assertCount(1, $telemetry->spans());
        static::assertSame([], $telemetry->metrics(self::DURATION));
        static::assertSame([], $telemetry->metrics(self::RETURNED_ROWS));
    }

    public function test_metrics_have_few_attributes(): void
    {
        $telemetry = new TelemetryContext();
        iterator_to_array(new TraceableTransport(
            new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS),
            $telemetry->config(clickhouse_telemetry_options(traceQueries: false, includeParameters: true)),
        )->stream('SELECT id FROM users WHERE id < {id:UInt8}', ['id' => 9])->rows);

        static::assertSame([], $telemetry->startedSpans());

        foreach ([self::DURATION, self::RETURNED_ROWS] as $name) {
            $metrics = $telemetry->metrics($name);

            static::assertCount(1, $metrics);
            static::assertSame(MetricType::HISTOGRAM, $metrics[0]->type);
            static::assertSame(
                ['db.system.name' => 'clickhouse', 'db.namespace' => 'default', 'db.operation.name' => 'SELECT'],
                array_filter(
                    $metrics[0]->attributes->normalize(),
                    static fn(string $key): bool => !str_starts_with($key, 'histogram.'),
                    ARRAY_FILTER_USE_KEY,
                ),
            );
        }

        static::assertSame('s', $telemetry->metrics(self::DURATION)[0]->unit);
        static::assertSame('{row}', $telemetry->metrics(self::RETURNED_ROWS)[0]->unit);
        static::assertEquals(3, $telemetry->metrics(self::RETURNED_ROWS)[0]->value);
    }

    public function test_metric_of_an_insert_has_the_table(): void
    {
        $telemetry = new TelemetryContext();
        new TraceableTransport(
            new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 1, 0)),
            $telemetry->config(),
        )->insert('users', ['id'], [[1]]);

        static::assertSame('users', $telemetry->metrics(self::DURATION)[0]->attributes->get('db.collection.name'));
    }

    public function test_no_span_when_tracing_is_suppressed(): void
    {
        $telemetry = new TelemetryContext(Context::root()->withSuppressedTracing());
        $transport = new TraceableTransport(
            new ScriptedTransport()
                ->willSummarize(new QuerySummary(null, 0, 0, 0, 0))
                ->willStream(self::COLUMNS, self::ROWS),
            $telemetry->config(),
        );
        $transport->execute('TRUNCATE TABLE users');

        static::assertSame(self::ROWS, iterator_to_array($transport->stream('SELECT id FROM users')->rows));
        static::assertSame([], $telemetry->spans());
    }

    #[DataProvider('operations')]
    public function test_operation(string $sql, string $operation): void
    {
        $telemetry = new TelemetryContext();
        new TraceableTransport(
            new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 0, 0)),
            $telemetry->config(),
        )->execute($sql);

        static::assertSame($operation, $telemetry->spans()[0]->name());
        static::assertSame($operation, $telemetry->spans()[0]->attributes()['db.operation.name']);
    }

    public function test_operation_that_is_not_known(): void
    {
        $telemetry = new TelemetryContext();
        new TraceableTransport(
            new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 0, 0)),
            $telemetry->config(),
        )->execute('/* never closed');

        static::assertSame('query', $telemetry->spans()[0]->name());
        static::assertArrayNotHasKey('db.operation.name', $telemetry->spans()[0]->attributes());
    }

    public function test_parameters_are_off_by_default(): void
    {
        $telemetry = new TelemetryContext();
        new TraceableTransport(
            new ScriptedTransport(clickhouse_connection_params(password: 'private-password'))->willSummarize(
                new QuerySummary(null, 0, 0, 0, 0),
            ),
            $telemetry->config(clickhouse_telemetry_options(
                logQueries: true,
                maxParameters: 5,
                maxParameterLength: 50,
            )),
        )->execute('SELECT {name:String}', ['name' => 'private-value']);

        static::assertStringNotContainsString('private-', serialize($telemetry->spans()[0]->normalize()));
        static::assertStringNotContainsString('private-', serialize($telemetry->logs()[0]->record->normalize()));
    }

    #[TestWith([10, 10])]
    #[TestWith([2, 2])]
    #[TestWith([0, 0])]
    #[TestWith([null, 12])]
    public function test_number_of_parameters(?int $maxParameters, int $expected): void
    {
        $telemetry = new TelemetryContext();
        $names = array_map(static fn(int $number): string => 'p' . $number, range(1, 12));
        $parameters = [];

        foreach ($names as $name) {
            $parameters[$name] = $name;
        }

        new TraceableTransport(
            new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 0, 0)),
            $telemetry->config(clickhouse_telemetry_options(includeParameters: true, maxParameters: $maxParameters)),
        )->execute('SELECT 1', $parameters);

        static::assertCount($expected, array_filter(
            $telemetry->spans()[0]->attributes(),
            static fn(string $key): bool => str_starts_with($key, 'db.query.parameter.'),
            ARRAY_FILTER_USE_KEY,
        ));
    }

    /**
     * @param Parameter $value
     */
    #[TestWith([null, 'NULL'])]
    #[TestWith([true, 'true'])]
    #[TestWith([false, 'false'])]
    #[TestWith([1.5, '1.5'])]
    #[TestWith(['text', 'text'])]
    #[TestWith([['a', 1], '["a",1]'])]
    #[TestWith([["a\xff"], '["a\ufffd"]'])]
    #[TestWith([["a\xff", NAN], '["a\ufffd",0]'])]
    #[TestWith([new DateTimeImmutable('2026-07-15 12:00:00 UTC'), '2026-07-15T12:00:00+00:00'])]
    #[TestWith([Priority::HIGH, '10'])]
    #[TestWith([new stdClass(), 'stdClass'])]
    public function test_text_of_a_parameter(mixed $value, string $text): void
    {
        $telemetry = new TelemetryContext();
        new TraceableTransport(
            new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 0, 0)),
            $telemetry->config(clickhouse_telemetry_options(includeParameters: true)),
        )->execute('SELECT {x:String}', ['x' => $value]);

        static::assertSame($text, $telemetry->spans()[0]->attributes()['db.query.parameter.x']);
    }

    #[TestWith([100, 104])]
    #[TestWith([200, 200])]
    #[TestWith([null, 200])]
    public function test_length_of_a_parameter(?int $maxParameterLength, int $expected): void
    {
        $telemetry = new TelemetryContext();
        new TraceableTransport(
            new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 0, 0)),
            $telemetry->config(clickhouse_telemetry_options(
                includeParameters: true,
                maxParameterLength: $maxParameterLength,
            )),
        )->execute('SELECT {x:String}', ['x' => str_repeat('a', 200)]);

        static::assertSame(
            $expected === 200 ? str_repeat('a', 200) : str_repeat('a', 100) . ' ...',
            $telemetry->spans()[0]->attributes()['db.query.parameter.x'],
        );
    }

    public function test_a_cut_keeps_whole_characters(): void
    {
        $telemetry = new TelemetryContext();
        new TraceableTransport(
            new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 0, 0)),
            $telemetry->config(clickhouse_telemetry_options(includeParameters: true, maxParameterLength: 5)),
        )->execute('SELECT {x:String}', ['x' => 'ąąąą']);

        static::assertSame('ąą ...', $telemetry->spans()[0]->attributes()['db.query.parameter.x']);
    }

    #[TestWith([20, 'SELECT aaaaaaaaaaaaa ...'])]
    #[TestWith([37, 'SELECT aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'])]
    #[TestWith([null, 'SELECT aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'])]
    public function test_length_of_the_query(?int $maxQueryLength, string $expected): void
    {
        $telemetry = new TelemetryContext();
        $inner = new ScriptedTransport()->willSummarize(new QuerySummary(null, 0, 0, 0, 0));
        new TraceableTransport(
            $inner,
            $telemetry->config(clickhouse_telemetry_options(maxQueryLength: $maxQueryLength)),
        )->execute('SELECT ' . str_repeat('a', 30));

        static::assertSame($expected, $telemetry->spans()[0]->attributes()['db.query.text']);
        static::assertSame('SELECT ' . str_repeat('a', 30), $inner->queries[0]['sql']);
    }

    public function test_value_that_the_transport_refuses(): void
    {
        $telemetry = new TelemetryContext();
        $error = new InvalidArgumentException('Parameter "x" has a value of type stdClass.');
        $transport = new TraceableTransport(
            new ScriptedTransport()->willRefuse($error),
            $telemetry->config(clickhouse_telemetry_options(includeParameters: true)),
        );

        try {
            $transport->stream('SELECT {x:String}', ['x' => [new stdClass(), "\xff"]]);
            static::fail('The error did not come out.');
        } catch (InvalidArgumentException $e) {
            static::assertSame($error, $e);
        }

        static::assertSame('[{},"\ufffd"]', $telemetry->spans()[0]->attributes()['db.query.parameter.x']);
        static::assertSame(InvalidArgumentException::class, $telemetry->spans()[0]->attributes()['error.type']);
    }

    public function test_port(): void
    {
        $telemetry = new TelemetryContext();
        new TraceableTransport(
            new ScriptedTransport(clickhouse_connection_params(port: 8123))->willSummarize(
                new QuerySummary(null, 0, 0, 0, 0),
            ),
            $telemetry->config(),
        )->execute('SELECT 1');

        static::assertSame(8123, $telemetry->spans()[0]->attributes()['server.port']);
    }

    public function test_parameters_of_the_connection(): void
    {
        $parameters = clickhouse_connection_params('shop');

        static::assertSame(
            $parameters,
            new TraceableTransport(new ScriptedTransport($parameters), new TelemetryContext()->config())->parameters(),
        );
    }

    public function test_stream(): void
    {
        $telemetry = new TelemetryContext();
        $inner = new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS);
        $result = new TraceableTransport($inner, $telemetry->config())->stream('SELECT id FROM users');

        static::assertSame(self::COLUMNS, $result->columns);
        static::assertSame(1, $inner->readRows);
        static::assertSame([], $telemetry->spans());
        static::assertSame(self::ROWS, iterator_to_array($result->rows));
        static::assertCount(1, $telemetry->spans());
        static::assertSame('SELECT', $telemetry->spans()[0]->name());
        static::assertSame(3, $telemetry->spans()[0]->attributes()['db.response.returned_rows']);
        static::assertNull($telemetry->spans()[0]->status());
    }

    /**
     * @param list<array<string, mixed>> $rows
     */
    #[TestWith([self::ROWS])]
    #[TestWith([[]])]
    public function test_stream_with_a_query_id(array $rows): void
    {
        $telemetry = new TelemetryContext();
        $result = new TraceableTransport(
            new ScriptedTransport()->willStream(self::COLUMNS, $rows, queryId: 'query-id'),
            $telemetry->config(),
        )->stream('SELECT id FROM users');

        static::assertSame('query-id', $result->queryId);
        static::assertSame($rows, iterator_to_array($result->rows));
        static::assertCount(1, $telemetry->spans());
        static::assertSame('query-id', $telemetry->spans()[0]->attributes()['flow.db.query.id']);
    }

    public function test_stream_with_a_query_id_and_metrics_only(): void
    {
        static::assertSame(
            'query-id',
            new TraceableTransport(
                new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS, queryId: 'query-id'),
                new TelemetryContext()->config(clickhouse_telemetry_options(traceQueries: false)),
            )->stream('SELECT id FROM users')->queryId,
        );
    }

    public function test_stream_without_a_query_id(): void
    {
        $telemetry = new TelemetryContext();
        $result = new TraceableTransport(
            new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS),
            $telemetry->config(),
        )->stream('SELECT id FROM users');

        static::assertNull($result->queryId);
        static::assertSame(self::ROWS, iterator_to_array($result->rows));
        static::assertArrayNotHasKey('flow.db.query.id', $telemetry->spans()[0]->attributes());
    }

    public function test_stream_without_rows(): void
    {
        $telemetry = new TelemetryContext();

        static::assertSame(
            [],
            iterator_to_array(new TraceableTransport(
                new ScriptedTransport()->willStream(self::COLUMNS, []),
                $telemetry->config(),
            )->stream('SELECT id FROM users')->rows),
        );
        static::assertCount(1, $telemetry->spans());
        static::assertSame(0, $telemetry->spans()[0]->attributes()['db.response.returned_rows']);
    }

    public function test_stream_that_is_refused(): void
    {
        $telemetry = new TelemetryContext();
        $error = QueryException::refused(400, 'Code: 62. DB::Exception: Syntax error.', 'SELECT', 'query-id');
        $transport = new TraceableTransport(new ScriptedTransport()->willRefuse($error), $telemetry->config());

        try {
            $transport->stream('SELECT');
            static::fail('The error did not come out.');
        } catch (QueryException $e) {
            static::assertSame($error, $e);
        }

        static::assertCount(1, $telemetry->spans());
        static::assertCount(1, $telemetry->spans()[0]->events());
        static::assertSame('62', $telemetry->spans()[0]->attributes()['db.response.status_code']);
    }

    #[TestWith([0])]
    #[TestWith([2])]
    public function test_stream_that_fails(int $rows): void
    {
        $telemetry = new TelemetryContext();
        $error = new RuntimeException('The response is cut.');
        $read = 0;
        $inner = new ScriptedTransport()->willStream(self::COLUMNS, array_slice(self::ROWS, 0, $rows), $error);

        try {
            foreach (new TraceableTransport($inner, $telemetry->config())->stream('SELECT id FROM users')->rows as $_) {
                $read++;
            }

            static::fail('The error did not come out.');
        } catch (RuntimeException $e) {
            static::assertSame($error, $e);
        }

        static::assertSame($rows, $read);
        static::assertCount(1, $telemetry->spans());
        static::assertCount(1, $telemetry->spans()[0]->events());
        static::assertTrue($telemetry->spans()[0]->status()?->isError());
        static::assertSame($rows, $telemetry->spans()[0]->attributes()['db.response.returned_rows']);
    }

    public function test_stream_that_is_left(): void
    {
        $telemetry = new TelemetryContext();
        $inner = new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS);

        foreach (new TraceableTransport($inner, $telemetry->config())->stream('SELECT id FROM users')->rows as $_) {
            break;
        }

        static::assertSame(1, $inner->destroyedStreams);
        static::assertCount(1, $telemetry->spans());
        static::assertSame(1, $telemetry->spans()[0]->attributes()['db.response.returned_rows']);
        static::assertNull($telemetry->spans()[0]->status());
    }

    public function test_stream_that_nobody_reads(): void
    {
        $telemetry = new TelemetryContext();
        $result = new TraceableTransport(
            new ScriptedTransport()->willStream(self::COLUMNS, self::ROWS),
            $telemetry->config(),
        )->stream('SELECT id FROM users');

        static::assertSame([], $telemetry->spans());

        unset($result);

        static::assertCount(1, $telemetry->spans());
        static::assertSame(1, $telemetry->spans()[0]->attributes()['db.response.returned_rows']);
        static::assertEquals(1, $telemetry->metrics(self::RETURNED_ROWS)[0]->value);
    }
}
