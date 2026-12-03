<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\Reader;

use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\Filter\All;
use Flow\Parquet\Filter\Binding\BoundFilter;
use Flow\Parquet\Filter\Filter;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\Reader\ReadPlan;
use Flow\Parquet\Reader\RowSelection;
use Flow\Parquet\Reader\RowSelector;
use Flow\Parquet\Tests\Double\InMemoryIndexes;
use Flow\Parquet\Tests\Double\SpyFooter;
use Flow\Parquet\Tests\Mother\FooterMother;
use Flow\Parquet\Tests\Mother\PageIndexMother;
use Flow\Parquet\Tests\Mother\ReadPlanMother;
use Flow\Parquet\Tests\Mother\SbbfMother;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Flow\Parquet\DSL\parquet_column;

final class ReadPlanTest extends TestCase
{
    public function test_matched_rows_over_another_row_count_are_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'A read plan selection and its matched rows must cover the same rows',
        );

        new ReadPlan(RowSelection::all(3), RowSelection::all(2), new InMemoryIndexes());
    }

    public function test_matched_rows_outside_the_selection_are_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('A read plan can match only rows it selects');

        new ReadPlan(RowSelection::window(5, 2), RowSelection::all(5), new InMemoryIndexes());
    }

    public function test_a_window_plan_reads_and_matches_the_window(): void
    {
        static::assertEquals(
            new ReadPlan(
                RowSelection::window(5, 1, 2),
                RowSelection::window(5, 1, 2),
                $indexes = new InMemoryIndexes(),
            ),
            ReadPlan::window(5, $indexes, 1, 2),
        );
    }

    public function test_without_a_filter_the_window_is_read_and_matched_and_no_statistics_are_read(): void
    {
        $footer = new SpyFooter(Schema::with(FlatColumn::int64('id')), 10);
        $indexes = new InMemoryIndexes();

        static::assertEquals(ReadPlanMother::window(10, 2, 5), ReadPlan::forFilter($footer, $indexes, null, 2, 5));
        static::assertSame([], $footer->rowGroupChunkReads);
        static::assertSame([], $indexes->reads);
    }

    public function test_a_limit_beside_a_wholly_bound_filter_counts_the_rows_the_row_filter_keeps(): void
    {
        $footer = FooterMother::idGroups([1, 2], [3, 4], [5, 6]);
        $filter = BoundFilter::bind(parquet_column('id')->greaterThan(1), $footer->schema(), new Options());

        $plan = ReadPlan::forFilter($footer, new InMemoryIndexes(), $filter, 1, 3);

        static::assertEquals(RowSelection::window(6, 1), $plan->selection);
        static::assertSame($filter, $plan->rowFilter);
        static::assertSame(3, $plan->limit);
    }

    public function test_a_negative_offset_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('A read plan offset cannot be negative, got -1');

        new ReadPlan(RowSelection::all(3), RowSelection::none(3), new InMemoryIndexes(), offset: -1);
    }

    public function test_an_offset_without_a_row_filter_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'A read plan offset counts the rows its row filter keeps, and it has none',
        );

        new ReadPlan(RowSelection::all(3), RowSelection::none(3), new InMemoryIndexes(), offset: 1);
    }

    public function test_an_offset_beside_a_wholly_bound_filter_counts_the_rows_the_row_filter_keeps(): void
    {
        $footer = FooterMother::idGroups([1, 2], [3, 4], [5, 6]);
        $filter = BoundFilter::bind(parquet_column('id')->greaterThan(1), $footer->schema(), new Options());

        $plan = ReadPlan::forFilter($footer, new InMemoryIndexes(), $filter, limit: 3, offset: 2);

        static::assertEquals(RowSelection::all(6), $plan->selection);
        static::assertSame($filter, $plan->rowFilter);
        static::assertSame(2, $plan->offset);
        static::assertSame(3, $plan->limit);
    }

    public function test_an_offset_without_a_filter_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'An offset counts the rows returned, which a plan cannot honour unless the file answers every conjunct of '
            . 'its filter exactly',
        );

        ReadPlan::forFilter(FooterMother::idGroups([1, 2]), new InMemoryIndexes(), null, offset: 1);
    }

    #[DataProvider('filters_not_wholly_bound')]
    public function test_an_offset_beside_a_filter_not_wholly_bound_is_refused(Filter $filter): void
    {
        $footer = new SpyFooter(Schema::with(FlatColumn::int64('id')), 10);

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'An offset counts the rows returned, which a plan cannot honour unless the file answers every conjunct of '
            . 'its filter exactly',
        );

        ReadPlan::forFilter(
            $footer,
            new InMemoryIndexes(),
            BoundFilter::bind($filter, $footer->schema(), new Options()),
            offset: 1,
        );
    }

    public function test_a_limit_beside_an_empty_all_reads_the_window_without_a_row_filter(): void
    {
        $footer = FooterMother::idGroups([1, 2], [3, 4], [5, 6]);

        $plan = ReadPlan::forFilter(
            $footer,
            new InMemoryIndexes(),
            BoundFilter::bind(new All(), $footer->schema(), new Options()),
            0,
            2,
        );

        static::assertEquals(RowSelection::all(6), $plan->selection);
        static::assertNull($plan->rowFilter);
        static::assertSame(2, $plan->limit);
    }

    public function test_a_filtered_plan_without_a_limit_carries_the_row_filter_and_no_limit(): void
    {
        $footer = FooterMother::idGroups([1, 2], [3, 4], [5, 6]);
        $kept = parquet_column('id')->equals(1);

        $plan = ReadPlan::forFilter(
            $footer,
            new InMemoryIndexes(),
            BoundFilter::bind($kept->and(parquet_column('id')->equals('1')), $footer->schema(), new Options()),
        );

        static::assertSame($kept, $plan->rowFilter?->filter());
        static::assertNull($plan->limit);
    }

    /**
     * @return Generator<string, array{Filter}>
     */
    public static function filters_not_wholly_bound(): Generator
    {
        yield 'partly bound' => [parquet_column('id')->equals(1)->and(parquet_column('id')->equals('1'))];
        yield 'unbound' => [parquet_column('id')->equals('1')];
    }

    #[DataProvider('filters_not_wholly_bound')]
    public function test_a_limit_beside_a_filter_not_wholly_bound_is_refused(Filter $filter): void
    {
        $footer = new SpyFooter(Schema::with(FlatColumn::int64('id')), 10);

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'A limit counts the rows returned, which a plan cannot honour unless the file answers every conjunct of '
            . 'its filter exactly',
        );

        ReadPlan::forFilter(
            $footer,
            new InMemoryIndexes(),
            BoundFilter::bind($filter, $footer->schema(), new Options()),
            0,
            10,
        );
    }

    public function test_a_limit_of_zero_beside_a_filter_reads_no_row_and_no_footer_statistics(): void
    {
        $footer = new SpyFooter(Schema::with(FlatColumn::int64('id')), 10);

        static::assertEquals(
            ReadPlanMother::window(10, 0, 0),
            ReadPlan::forFilter(
                $footer,
                new InMemoryIndexes(),
                BoundFilter::bind(parquet_column('id')->equals(1), $footer->schema(), new Options()),
                limit: 0,
            ),
        );
        static::assertSame([], $footer->rowGroupChunkReads);
    }

    public function test_a_group_the_bloom_filter_drops_reads_no_page_index(): void
    {
        $footer = FooterMother::idGroups([0, 10], [0, 10]);
        $id = FlatColumn::int64('id');
        $indexes = new InMemoryIndexes(
            ['id' => [PageIndexMother::int64([[0, 10]]), PageIndexMother::int64([[0, 10]])]],
            ['id' => [PageIndexMother::pagesAt(0), PageIndexMother::pagesAt(0)]],
            ['id' => [SbbfMother::with($id, 0, 10), SbbfMother::with($id, 4)]],
        );

        static::assertEquals(
            new RowSelection(new RowSelector(2, true), new RowSelector(2, false)),
            ReadPlan::forFilter(
                $footer,
                $indexes,
                BoundFilter::bind(parquet_column('id')->equals(4), $footer->schema(), new Options()),
            )->selection,
        );
        static::assertSame(
            [
                ['bloomFilter', 'id', 0],
                ['bloomFilter', 'id', 1],
                ['columnIndex', 'id', 1],
                ['offsetIndex', 'id', 1],
            ],
            $indexes->reads,
        );
    }

    public function test_a_filter_asks_the_footer_for_the_bound_columns_only(): void
    {
        $id = FlatColumn::int64('id');
        $footer = new SpyFooter(Schema::with($id, FlatColumn::string('name')));

        ReadPlan::forFilter(
            $footer,
            new InMemoryIndexes(),
            BoundFilter::bind(
                parquet_column('id')->greaterThan(1)->and(parquet_column('missing')->isNull()),
                $footer->schema(),
                new Options(),
            ),
        );

        static::assertEquals([[$id]], $footer->rowGroupChunkReads);
    }

    public function test_the_row_groups_statistics_narrow_the_window_from_its_offset_in_raw_rows(): void
    {
        $footer = FooterMother::idGroups([1, 2], [3, 4], [5, 6]);
        $filter = BoundFilter::bind(parquet_column('id')->greaterThan(2), $footer->schema(), new Options());
        $kept = new RowSelection(new RowSelector(2, true), new RowSelector(4, false));
        $fromThird = new RowSelection(new RowSelector(3, true), new RowSelector(3, false));
        $indexes = new InMemoryIndexes();

        static::assertEquals(
            new ReadPlan($kept, $kept, $indexes, $filter),
            ReadPlan::forFilter($footer, $indexes, $filter),
        );
        static::assertEquals(
            new ReadPlan($fromThird, $fromThird, $indexes, $filter),
            ReadPlan::forFilter($footer, $indexes, $filter, 3),
        );
    }

    public function test_the_page_index_narrows_the_row_groups_the_statistics_keep(): void
    {
        $footer = FooterMother::oneGroup(10, FlatColumn::int64('a'));
        $pages = new RowSelection(new RowSelector(5, true), new RowSelector(5, false));

        $indexes = new InMemoryIndexes(['a' => [PageIndexMother::int64([
            [0, 4],
            [5, 9],
        ])]], ['a' => [PageIndexMother::pagesAt(0, 5)]]);
        $filter = BoundFilter::bind(parquet_column('a')->greaterThanOrEqual(5), $footer->schema(), new Options());
        $plan = ReadPlan::forFilter($footer, $indexes, $filter);

        static::assertEquals(new ReadPlan($pages, $pages, $indexes, $filter), $plan);
        static::assertSame($indexes, $plan->indexes);
    }
}
