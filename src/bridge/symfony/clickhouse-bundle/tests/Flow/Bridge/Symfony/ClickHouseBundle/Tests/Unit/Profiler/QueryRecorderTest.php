<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\Profiler;

use DateTimeImmutable;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\QueryRecorder;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\RecordedQuery;
use Flow\ClickHouse\Migrations\MigrationState;
use InvalidArgumentException;
use LogicException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use stdClass;
use Stringable;

use function array_fill;
use function array_fill_keys;
use function array_map;
use function range;
use function serialize;
use function str_repeat;
use function strlen;
use function unserialize;

final class QueryRecorderTest extends TestCase
{
    public function test_starts_empty(): void
    {
        $recorder = new QueryRecorder();

        static::assertSame([], $recorder->queries());
        static::assertSame(0, $recorder->recordedCount());
        static::assertSame(0, $recorder->retainedCount());
        static::assertSame(0, $recorder->failedCount());
        static::assertSame(0.0, $recorder->totalDurationMs());
    }

    public function test_add_appends_in_order(): void
    {
        $recorder = new QueryRecorder();
        $first = new RecordedQuery('SELECT 1', [], 0.5, 1, false, null);
        $second = new RecordedQuery('SELECT {id:UInt8}', ['id' => 7], 1.5, 0, false, null);

        $recorder->add($first);
        $recorder->add($second);

        static::assertSame([$first, $second], $recorder->queries());
    }

    public function test_recorded_query_exposes_values(): void
    {
        $query = new RecordedQuery('SELECT * FROM t WHERE id = {id:UInt8}', ['id' => 42], 2.25, 1, true, 'boom');

        static::assertSame('SELECT * FROM t WHERE id = {id:UInt8}', $query->sql);
        static::assertSame(['id' => 42], $query->parameters);
        static::assertSame(2.25, $query->durationMs);
        static::assertSame(1, $query->rowCount);
        static::assertTrue($query->failed);
        static::assertSame('boom', $query->error);
        static::assertSame('default', $query->connection);
        static::assertNull($query->caller);
        static::assertFalse($query->parametersTruncated);
        static::assertFalse($query->statementTruncated);
    }

    public function test_evicts_oldest_entry_when_cap_reached(): void
    {
        $recorder = new QueryRecorder(maxQueries: 2);
        $first = new RecordedQuery('SELECT 1', [], 1.0, 1, false, null);
        $second = new RecordedQuery('SELECT 2', [], 1.0, 1, false, null);
        $third = new RecordedQuery('SELECT 3', [], 1.0, 1, false, null);

        $recorder->add($first);
        $recorder->add($second);

        static::assertSame([$first, $second], $recorder->queries());

        $recorder->add($third);

        static::assertSame([$second, $third], $recorder->queries());
    }

    public function test_totals_survive_eviction(): void
    {
        $recorder = new QueryRecorder(maxQueries: 1);
        $recorder->add(new RecordedQuery('BAD 1', [], 2.0, null, true, 'boom'));
        $recorder->add(new RecordedQuery('BAD 2', [], 1.0, null, true, 'boom'));
        $recorder->add(new RecordedQuery('SELECT 1', [], 3.5, 1, false, null));

        static::assertSame(3, $recorder->recordedCount());
        static::assertSame(1, $recorder->retainedCount());
        static::assertSame(2, $recorder->failedCount());
        static::assertSame(6.5, $recorder->totalDurationMs());
    }

    public function test_reset_clears_entries_and_totals(): void
    {
        $recorder = new QueryRecorder();
        $recorder->add(new RecordedQuery('BAD', [], 2.0, null, true, 'boom'));

        $recorder->reset();

        static::assertSame([], $recorder->queries());
        static::assertSame(0, $recorder->recordedCount());
        static::assertSame(0, $recorder->retainedCount());
        static::assertSame(0, $recorder->failedCount());
        static::assertSame(0.0, $recorder->totalDurationMs());
    }

    public function test_defaults_at_their_limits(): void
    {
        $recorder = new QueryRecorder();
        $query = new RecordedQuery(
            str_repeat('a', 1000),
            array_fill_keys(array_map(static fn(int $number): string => 'p' . $number, range(1, 100)), 1),
            1.0,
            1,
            false,
            null,
        );

        foreach (array_fill(0, 1001, $query) as $entry) {
            $recorder->add($entry);
        }

        static::assertSame($query, $recorder->queries()[0]);
        static::assertSame(1000, $recorder->retainedCount());

        $recorder->add(
            new RecordedQuery(str_repeat('a', 1001), $query->parameters + ['p101' => 1], 1.0, 1, false, null),
        );

        static::assertSame(str_repeat('a', 1000) . ' ...', $recorder->queries()[999]->sql ?? null);
        static::assertTrue($recorder->queries()[999]->statementTruncated);
        static::assertSame([], $recorder->queries()[999]->parameters);
        static::assertTrue($recorder->queries()[999]->parametersTruncated);
    }

    /**
     * @param array<string, int> $parameters
     */
    #[TestWith([true, 2, ['a' => 1], true])]
    #[TestWith([true, 2, ['a' => 1, 'b' => 2], true])]
    #[TestWith([true, 2, ['a' => 1, 'b' => 2, 'c' => 3], false])]
    #[TestWith([true, 0, [], true])]
    #[TestWith([true, 0, ['a' => 1], false])]
    #[TestWith([true, null, ['a' => 1, 'b' => 2, 'c' => 3], true])]
    #[TestWith([false, null, ['a' => 1], false])]
    #[TestWith([false, 2, ['a' => 1], false])]
    #[TestWith([false, 2, [], true])]
    public function test_parameters_are_kept_with_their_names_or_dropped(
        bool $includeParameters,
        ?int $max,
        array $parameters,
        bool $kept,
    ): void {
        $recorder = new QueryRecorder(includeParameters: $includeParameters, maxRetainedParameters: $max);
        $recorder->add(new RecordedQuery('SELECT 1', $parameters, 1.0, 1, false, null));

        static::assertSame($kept ? $parameters : [], $recorder->queries()[0]->parameters ?? null);
        static::assertSame(!$kept, $recorder->queries()[0]->parametersTruncated);
    }

    #[TestWith([9, 'SELECT 1', false])]
    #[TestWith([8, 'SELECT 1', false])]
    #[TestWith([7, 'SELECT  ...', true])]
    #[TestWith([1, 'S ...', true])]
    #[TestWith([null, 'SELECT 1', false])]
    public function test_a_long_statement_is_cut(?int $max, string $sql, bool $truncated): void
    {
        $recorder = new QueryRecorder(maxQueryLength: $max);
        $recorder->add(new RecordedQuery('SELECT 1', [], 1.0, 1, false, null));

        static::assertSame($sql, $recorder->queries()[0]->sql ?? null);
        static::assertSame($truncated, $recorder->queries()[0]->statementTruncated);
    }

    public function test_a_cut_entry_keeps_every_other_field(): void
    {
        $recorder = new QueryRecorder(maxQueryLength: 5, maxRetainedParameters: 0);
        $recorder->add(
            new RecordedQuery(
                'SELECT {id:UInt8}',
                ['id' => 42],
                12.5,
                7,
                true,
                'boom',
                'analytics',
                '/app/Repo.php:10',
            ),
        );

        static::assertEquals(
            [new RecordedQuery('SELEC ...', [], 12.5, 7, true, 'boom', 'analytics', '/app/Repo.php:10', true, true)],
            $recorder->queries(),
        );
    }

    public function test_parameters_are_stored_in_a_form_that_always_serializes(): void
    {
        $recorder = new QueryRecorder();
        $recorder->add(
            new RecordedQuery(
                'SELECT 1',
                [
                    'text' => new class implements Stringable {
                        public function __serialize(): array
                        {
                            throw new LogicException('This object refuses serialization.');
                        }

                        public function __toString(): string
                        {
                            return 'a text';
                        }
                    },
                    'state' => MigrationState::FAILED,
                    'list' => [1, 'a', null, [true, MigrationState::PENDING]],
                ],
                1.0,
                1,
                false,
                null,
            ),
        );

        static::assertSame(
            ['text' => 'a text', 'state' => 'failed', 'list' => [1, 'a', null, [true, 'pending']]],
            $recorder->queries()[0]->parameters,
        );
        static::assertEquals($recorder->queries(), unserialize(serialize($recorder->queries())));
        static::assertFalse($recorder->queries()[0]->parametersTruncated);
    }

    public function test_a_parameter_that_loses_its_value_marks_the_entry(): void
    {
        $recorder = new QueryRecorder();
        $recorder->add(
            new RecordedQuery(
                'SELECT 1',
                ['at' => new DateTimeImmutable('2027-01-01 10:00:00+02:00'), 'other' => [new stdClass()]],
                1.0,
                1,
                false,
                null,
            ),
        );

        static::assertSame(
            ['at' => '2027-01-01 10:00:00.000000 +02:00', 'other' => [stdClass::class]],
            $recorder->queries()[0]->parameters,
        );
        static::assertTrue($recorder->queries()[0]->parametersTruncated);
    }

    public function test_a_cut_never_splits_a_character(): void
    {
        $recorder = new QueryRecorder(maxQueryLength: 9);
        $recorder->add(new RecordedQuery("SELECT 'é'", [], 1.0, 1, false, null));

        static::assertSame("SELECT ' ...", $recorder->queries()[0]->sql ?? null);
    }

    public function test_entries_stay_a_list_in_order_far_past_the_limit(): void
    {
        $recorder = new QueryRecorder(maxQueries: 3);

        foreach (range(1, 20) as $number) {
            $recorder->add(new RecordedQuery('SELECT ' . $number, [], 1.0, 1, false, null));
        }

        static::assertSame(
            ['SELECT 18', 'SELECT 19', 'SELECT 20'],
            array_map(static fn(RecordedQuery $query): string => $query->sql, $recorder->queries()),
        );
        static::assertSame(3, $recorder->retainedCount());
        static::assertSame(20, $recorder->recordedCount());
    }

    public function test_every_kept_entry_is_within_the_limits(): void
    {
        $recorder = new QueryRecorder(maxQueries: 100, maxQueryLength: 1000, maxRetainedParameters: 10);

        for ($i = 0; $i < 300; $i++) {
            $recorder->add(
                new RecordedQuery(
                    str_repeat('a', 5_000) . $i,
                    array_fill_keys(array_map(static fn(int $number): string => 'p' . $number, range(1, 11)), $i),
                    1.0,
                    1,
                    false,
                    null,
                ),
            );
        }

        static::assertSame(100, $recorder->retainedCount());
        static::assertSame(300, $recorder->recordedCount());

        foreach ($recorder->queries() as $query) {
            static::assertLessThan(5_000, strlen($query->sql));
            static::assertTrue($query->statementTruncated);
            static::assertSame([], $query->parameters);
            static::assertTrue($query->parametersTruncated);
        }
    }

    #[TestWith([0])]
    #[TestWith([-1])]
    public function test_refuses_max_queries_below_one(int $max): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('QueryRecorder::$maxQueries must be at least 1, got ' . $max);

        new QueryRecorder(maxQueries: $max);
    }

    public function test_refuses_max_query_length_below_one(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('QueryRecorder::$maxQueryLength must be at least 1, got 0');

        new QueryRecorder(maxQueryLength: 0);
    }

    public function test_refuses_negative_max_retained_parameters(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('QueryRecorder::$maxRetainedParameters must not be negative, got -1');

        new QueryRecorder(maxRetainedParameters: -1);
    }
}
