<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\Tests\Context\AggregatorRoundTrip;
use Flow\ETL\Tests\Context\RankingContext;
use Flow\ETL\Tests\Double\ProgressSpy;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\RowsMother;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\rank;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\window;

final class RankTest extends FlowTestCase
{
    public function test_describe_round_trips(): void
    {
        [$original, $copy] = AggregatorRoundTrip::windowed(rank()->over(
            window()->partitionBy(ref('d'))->orderBy(ref('v')->desc()),
        ));

        static::assertSame($original, $copy);
    }

    public function test_rank_over_ascending_order(): void
    {
        static::assertSame(
            [1, 2, 3, 3, 3],
            rank()
                ->over(window()->orderBy(ref('salary')))
                ->values(RankingContext::salariesAscending(), flow_context()->backend(), new VoidProgress()),
        );
    }

    public function test_rank_over_descending_order(): void
    {
        static::assertSame(
            [1, 1, 1, 4, 5],
            rank()
                ->over(window()->orderBy(ref('salary')->desc()))
                ->values(RankingContext::salariesDescending(), flow_context()->backend(), new VoidProgress()),
        );
    }

    /**
     * Peers must match on every ORDER BY column, so adding a distinct second column breaks every tie.
     */
    public function test_rank_over_multiple_order_columns(): void
    {
        static::assertSame(
            [1, 2, 3, 4, 5],
            rank()
                ->over(window()->orderBy(ref('salary')->desc(), ref('id')))
                ->values(RankingContext::salariesDescending(), flow_context()->backend(), new VoidProgress()),
        );
    }

    public function test_rank_requires_an_order_by(): void
    {
        $this->expectExceptionMessageIsOrContains('Rank window function requires to be ordered by one column');

        rank()
            ->over(window())
            ->values(
                array_to_rows([['salary' => 6000]], schema(int_schema('salary'))),
                flow_context()->backend(),
                new VoidProgress(),
            );
    }

    public function test_rank_without_over_clause(): void
    {
        $this->expectExceptionMessageIsOrContains('Window function "rank()" requires an OVER clause.');

        rank()->values(RankingContext::salariesDescending(), flow_context()->backend(), new VoidProgress());
    }

    public function test_with_children_returns_the_same_leaf(): void
    {
        $function = rank();

        static::assertSame([], $function->children());
        static::assertSame($function, $function->withChildren([]));
    }

    public function test_reports_a_long_partition_to_the_progress(): void
    {
        $progress = new ProgressSpy();

        rank()
            ->over(window()->orderBy(ref('id')))
            ->values(RowsMother::sequentialIds(2500), flow_context()->backend(), $progress->stage(StageName::window));

        static::assertSame([['window', 1000], ['window', 1000], ['window', 500]], $progress->advancedCalls());
    }
}
