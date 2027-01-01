<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Exception\InvalidLogicException;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Runtime\Task\HashedInputs;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Tests\Context\GroupByContext;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Context\ShuffleScenarios;
use Flow\ETL\Values\Join\JoinType;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_column;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function iterator_to_array;
use function var_export;

final class HashedInputsTest extends TestCase
{
    public static function sides(): MemoryRowsStorage
    {
        $storage = new MemoryRowsStorage();
        $storage->append('l-0', ShuffleScenarios::left());
        $storage->close('l-0');
        $storage->append('r-0', ShuffleScenarios::right());
        $storage->close('r-0');

        return $storage;
    }

    public function test_one_side_reads_its_ids_in_order(): void
    {
        $storage = new MemoryRowsStorage();
        $storage->append('s-0-3', array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))));
        $storage->append('s-2-3', array_to_rows([['id' => 5]], schema(int_schema('id'))));
        $storage->append('s-1-3', array_to_rows([['id' => 3], ['id' => 4]], schema(int_schema('id'))));
        $inputs = new HashedInputs([['s-0-3', 's-1-3', 's-2-3']], [5]);

        static::assertSame(
            [1, 2, 3, 4, 5],
            array_column(
                RowsStorageContext::rows($inputs->rows($storage, flow_context(), WorkerContext::readOnly())),
                'id',
            ),
        );
        static::assertSame(['s-0-3', 's-1-3', 's-2-3'], $inputs->ids());
    }

    public function test_a_stop_ends_one_side(): void
    {
        $storage = new MemoryRowsStorage();
        $storage->append('s-0-3', array_to_rows([['id' => 1]], schema(int_schema('id'))));
        $storage->append('s-1-3', array_to_rows([['id' => 2]], schema(int_schema('id'))));
        $rows = new HashedInputs([['s-0-3', 's-1-3']], [2])->rows($storage, flow_context(), WorkerContext::readOnly());

        $rows->current();
        $rows->send(Signal::STOP);

        static::assertFalse($rows->valid());
        static::assertNull($rows->getReturn());
    }

    #[TestWith([JoinType::inner])]
    #[TestWith([JoinType::left])]
    #[TestWith([JoinType::right])]
    #[TestWith([JoinType::left_anti])]
    public function test_two_sides_joined_equal_the_serial_join(JoinType $type): void
    {
        $joined = RowsStorageContext::rows(new HashedInputs(
            [['l-0'], ['r-0']],
            [4, 4],
            ShuffleScenarios::join($type),
        )->rows(self::sides(), flow_context(), WorkerContext::readOnly()));

        static::assertSame(
            var_export(
                ShuffleScenarios::sorted(RowsStorageContext::rows(ShuffleScenarios::join($type)->join(
                    GroupByContext::batches(ShuffleScenarios::left()),
                    GroupByContext::batches(ShuffleScenarios::right()),
                    flow_context()->backend(),
                ))),
                true,
            ),
            var_export(ShuffleScenarios::sorted($joined), true),
        );
        static::assertNotSame([], $joined);
        static::assertSame(['l-0', 'r-0'], new HashedInputs([['l-0'], ['r-0']], [4, 4])->ids());
    }

    public function test_the_smaller_side_is_built_which_sets_the_order_of_the_joined_rows(): void
    {
        $joined =
            /** @param list<int> $sizes */
            static fn(array $sizes): array => RowsStorageContext::rows(new HashedInputs(
                [['l-0'], ['r-0']],
                $sizes,
                ShuffleScenarios::join(JoinType::left),
            )->rows(self::sides(), flow_context(), WorkerContext::readOnly()));

        static::assertNotSame($joined([1, 2]), $joined([2, 1]));
        static::assertSame(ShuffleScenarios::sorted($joined([1, 2])), ShuffleScenarios::sorted($joined([2, 1])));
    }

    /**
     * @param list<int> $sizes
     * @param list<int|null> $leftKeys
     */
    #[TestWith([[1, 2], [1, 4, 2, null]])]
    #[TestWith([[2, 1], [1, 2, null, 4]])]
    #[TestWith([[1, 1], [1, 2, null, 4]])]
    #[TestWith([[], [1, 2, null, 4]])]
    public function test_the_left_side_is_built_only_when_it_is_the_smaller_one(array $sizes, array $leftKeys): void
    {
        static::assertSame($leftKeys, array_column(
            RowsStorageContext::rows(new HashedInputs(
                [['l-0'], ['r-0']],
                $sizes,
                ShuffleScenarios::join(JoinType::left),
            )->rows(self::sides(), flow_context(), WorkerContext::readOnly())),
            'k',
        ));
    }

    #[TestWith([JoinType::inner])]
    #[TestWith([JoinType::left])]
    public function test_either_side_built_joins_the_same_rows(JoinType $type): void
    {
        static::assertSame(
            var_export(
                ShuffleScenarios::sorted(RowsStorageContext::rows(new HashedInputs(
                    [['l-0'], ['r-0']],
                    [1, 100],
                    ShuffleScenarios::join($type),
                )->rows(self::sides(), flow_context(), WorkerContext::readOnly()))),
                true,
            ),
            var_export(
                ShuffleScenarios::sorted(RowsStorageContext::rows(new HashedInputs(
                    [['l-0'], ['r-0']],
                    [100, 1],
                    ShuffleScenarios::join($type),
                )->rows(self::sides(), flow_context(), WorkerContext::readOnly()))),
                true,
            ),
        );
    }

    /**
     * @param list<int> $sizes
     */
    #[TestWith([[1, 100]])]
    #[TestWith([[100, 1]])]
    public function test_a_stop_ends_the_join(array $sizes): void
    {
        $storage = new MemoryRowsStorage();
        $storage->append('l-0', array_to_rows([['k' => 1, 'l' => 'a']], ShuffleScenarios::leftSchema()));
        $storage->append('l-0', array_to_rows([['k' => 4, 'l' => 'd']], ShuffleScenarios::leftSchema()));
        $storage->append('r-0', array_to_rows([['k' => 1, 'r' => 'x']], ShuffleScenarios::rightSchema()));
        $storage->append('r-0', array_to_rows([['k' => 4, 'r' => 'z']], ShuffleScenarios::rightSchema()));
        $rows = new HashedInputs([['l-0'], ['r-0']], $sizes, ShuffleScenarios::join(JoinType::inner))->rows(
            $storage,
            flow_context(),
            WorkerContext::readOnly(),
        );

        $rows->current();
        $rows->send(Signal::STOP);

        static::assertFalse($rows->valid());
    }

    public function test_two_sides_without_a_join_are_refused(): void
    {
        $this->expectException(InvalidLogicException::class);
        $this->expectExceptionMessageIsOrContains('Two sides of a bucket are joined');

        iterator_to_array(new HashedInputs([['l-0'], ['r-0']], [4, 4])->rows(
            self::sides(),
            flow_context(),
            WorkerContext::readOnly(),
        ));
    }
}
