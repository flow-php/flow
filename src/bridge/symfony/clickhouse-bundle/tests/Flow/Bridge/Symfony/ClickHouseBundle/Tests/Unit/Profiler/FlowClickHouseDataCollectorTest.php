<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\Profiler;

use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\FlowClickHouseDataCollector;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\QueryRecorder;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\RecordedQuery;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use stdClass;

final class FlowClickHouseDataCollectorTest extends TestCase
{
    public function test_get_name_is_flow_clickhouse(): void
    {
        static::assertSame('flow_clickhouse', new FlowClickHouseDataCollector(new QueryRecorder())->getName());
    }

    public function test_late_collect_maps_recorded_queries(): void
    {
        $recorder = new QueryRecorder();
        $recorder->add(
            new RecordedQuery(
                'SELECT * FROM users WHERE id = {id:UInt64}',
                ['id' => 42],
                1.5,
                1,
                false,
                null,
                'default',
                '/app/Repo.php:10',
            ),
        );
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        static::assertSame(1, $collector->getQueryCount());
        static::assertSame(
            [
                'statement' => 'SELECT * FROM users WHERE id = {id:UInt64}',
                'parameters' => ['id' => 42],
                'returnedRows' => 1,
                'durationMs' => 1.5,
                'failed' => false,
                'error' => null,
                'connection' => 'default',
                'caller' => '/app/Repo.php:10',
                'explainable' => true,
                'runCount' => 1,
                'isDuplicate' => false,
                'parametersTruncated' => false,
                'statementTruncated' => false,
            ],
            $collector->getQueries()['default'][0],
        );
    }

    public function test_late_collect_counts_and_totals(): void
    {
        $recorder = new QueryRecorder();
        $recorder->add(new RecordedQuery('SELECT 1', [], 2.0, 1, false, null));
        $recorder->add(new RecordedQuery('SELECT 2', [], 3.0, 1, false, null));
        $recorder->add(new RecordedQuery('BAD SQL', [], 0.5, null, true, 'syntax error'));
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        static::assertSame(3, $collector->getQueryCount());
        static::assertSame(1, $collector->getFailedCount());
        static::assertSame(5.5, $collector->getTotalDurationMs());
    }

    public function test_groups_queries_by_connection(): void
    {
        $recorder = new QueryRecorder();
        $recorder->add(new RecordedQuery('SELECT 1', [], 1.0, 1, false, null, 'default'));
        $recorder->add(new RecordedQuery('SELECT 2', [], 1.0, 1, false, null, 'analytics'));
        $recorder->add(new RecordedQuery('SELECT 3', [], 1.0, 1, false, null, 'analytics'));
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        static::assertSame(['default', 'analytics'], $collector->getConnections());
        static::assertCount(1, $collector->getQueries()['default']);
        static::assertCount(2, $collector->getQueries()['analytics']);
    }

    public function test_detects_duplicate_statements(): void
    {
        $recorder = new QueryRecorder();
        $recorder->add(
            new RecordedQuery('SELECT * FROM users WHERE id = {id:UInt64}', ['id' => 1], 1.0, 1, false, null),
        );
        $recorder->add(
            new RecordedQuery('SELECT * FROM users WHERE id = {id:UInt64}', ['id' => 2], 1.0, 1, false, null),
        );
        $recorder->add(new RecordedQuery('SELECT * FROM posts', [], 1.0, 5, false, null));
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        $rows = $collector->getQueries()['default'];

        static::assertSame(1, $collector->getDuplicateCount());
        static::assertSame(2, $rows[0]['runCount']);
        static::assertTrue($rows[0]['isDuplicate']);
        static::assertSame(1, $rows[2]['runCount']);
        static::assertFalse($rows[2]['isDuplicate']);
    }

    #[TestWith(['SELECT 1', true])]
    #[TestWith(['  with cte as (select 1) select * from cte', true])]
    #[TestWith(["\nselect 1", true])]
    #[TestWith(['/* a /* nested */ note */ SELECT 1', true])]
    #[TestWith(["-- why\n(with x as (select 1) select * from x)", true])]
    #[TestWith(['-- SELECT 1', false])]
    #[TestWith(['INSERT INTO t (a) SELECT 1', false])]
    #[TestWith(['SHOW TABLES', false])]
    #[TestWith(['ALTER TABLE t DELETE WHERE a = 1', false])]
    #[TestWith(['CREATE TABLE t (a UInt8) ENGINE = Memory', false])]
    public function test_explainable_flag(string $statement, bool $expected): void
    {
        $recorder = new QueryRecorder();
        $recorder->add(new RecordedQuery($statement, [], 1.0, 1, false, null));
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        static::assertSame($expected, $collector->getQueries()['default'][0]['explainable']);
    }

    public function test_failed_query_is_not_explainable(): void
    {
        $recorder = new QueryRecorder();
        $recorder->add(new RecordedQuery('SELECT 1', [], 0.5, null, true, 'boom'));
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        $query = $collector->getQueries()['default'][0];

        static::assertTrue($query['failed']);
        static::assertSame('boom', $query['error']);
        static::assertFalse($query['explainable']);
    }

    public function test_cut_statement_is_not_explainable(): void
    {
        $recorder = new QueryRecorder(maxQueryLength: 8);
        $recorder->add(new RecordedQuery('SELECT * FROM users', [], 1.0, 1, false, null));
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        $query = $collector->getQueries()['default'][0];

        static::assertTrue($query['statementTruncated']);
        static::assertFalse($query['explainable']);
    }

    public function test_include_parameters_false_omits_parameters(): void
    {
        $recorder = new QueryRecorder(includeParameters: false);
        $recorder->add(new RecordedQuery('SELECT {id:UInt64}', ['id' => 42], 1.0, 1, false, null));
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        $query = $collector->getQueries()['default'][0];

        static::assertSame([], $query['parameters']);
        static::assertFalse($query['explainable']);
    }

    public function test_totals_are_accurate_after_eviction(): void
    {
        $recorder = new QueryRecorder(maxQueries: 1);
        $recorder->add(new RecordedQuery('SELECT 1', [], 2.0, 1, false, null));
        $recorder->add(new RecordedQuery('BAD SQL', [], 0.5, null, true, 'syntax error'));
        $recorder->add(new RecordedQuery('SELECT 2', [], 3.0, 1, false, null));
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        static::assertSame(3, $collector->getQueryCount());
        static::assertSame(1, $collector->getRetainedCount());
        static::assertSame(1, $collector->getFailedCount());
        static::assertSame(5.5, $collector->getTotalDurationMs());
        static::assertCount(1, $collector->getQueries()['default']);
    }

    public function test_parameters_truncated_is_exposed_and_not_explainable(): void
    {
        $recorder = new QueryRecorder(maxRetainedParameters: 1);
        $recorder->add(new RecordedQuery('SELECT {a:UInt8}, {b:UInt8}', ['a' => 1, 'b' => 2], 1.0, 1, false, null));
        $recorder->add(new RecordedQuery('SELECT {a:UInt8}', ['a' => 1], 1.0, 1, false, null));
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        $rows = $collector->getQueries()['default'];

        static::assertTrue($rows[0]['parametersTruncated']);
        static::assertFalse($rows[0]['explainable']);
        static::assertFalse($rows[1]['parametersTruncated']);
        static::assertTrue($rows[1]['explainable']);
    }

    public function test_query_with_a_parameter_that_lost_its_value_is_not_explainable(): void
    {
        $recorder = new QueryRecorder();
        $recorder->add(new RecordedQuery('SELECT {a:String}', ['a' => new stdClass()], 1.0, 1, false, null));
        $recorder->add(new RecordedQuery('SELECT {a:String}', ['a' => 'kept'], 1.0, 1, false, null));
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        static::assertSame(['a' => stdClass::class], $collector->getQueries()['default'][0]['parameters']);
        static::assertFalse($collector->getQueries()['default'][0]['explainable']);
        static::assertTrue($collector->getQueries()['default'][1]['explainable']);
    }

    public function test_query_without_any_parameters_stays_explainable(): void
    {
        $recorder = new QueryRecorder(includeParameters: false);
        $recorder->add(new RecordedQuery('SELECT now()', [], 1.0, 1, false, null));
        $collector = new FlowClickHouseDataCollector($recorder);

        $collector->lateCollect();

        static::assertTrue($collector->getQueries()['default'][0]['explainable']);
    }

    public function test_reset_clears_data_and_query_log(): void
    {
        $recorder = new QueryRecorder();
        $recorder->add(new RecordedQuery('SELECT 1', [], 1.0, 1, false, null));
        $collector = new FlowClickHouseDataCollector($recorder);
        $collector->lateCollect();

        $collector->reset();

        static::assertSame([], $collector->getQueries());
        static::assertSame(0, $collector->getQueryCount());
        static::assertSame([], $recorder->queries());
    }
}
