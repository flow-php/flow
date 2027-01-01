<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Operators\Join;

use Flow\ETL\Foundation\Exception\InvalidLogicException;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Operators\Join\BroadcastJoin;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Tests\Context\GroupByContext;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Context\ShuffleScenarios;
use Flow\ETL\Tests\Double\StopRecordingBatches;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\HashJoinMother;
use Flow\ETL\Values\Join\JoinType;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\join_on;

final class BroadcastJoinTest extends FlowTestCase
{
    public FilesystemRowsStorage $storage;

    protected function setUp(): void
    {
        $this->storage = ShuffleScenarios::storage();
        $this->storage->append('broadcast-r', ShuffleScenarios::right());
        $this->storage->close('broadcast-r');
    }

    #[TestWith([JoinType::inner])]
    #[TestWith([JoinType::left])]
    #[TestWith([JoinType::left_anti])]
    public function test_process_equals_the_resident_join(JoinType $type): void
    {
        static::assertSame(
            RowsStorageContext::rows(ShuffleScenarios::join($type)->join(
                GroupByContext::batches(ShuffleScenarios::left()),
                GroupByContext::batches(ShuffleScenarios::right()),
                flow_context()->backend(),
            )),
            RowsStorageContext::rows(new BroadcastJoin(
                ShuffleScenarios::join($type),
                'broadcast-r',
                $this->storage,
            )->process(GroupByContext::batches(ShuffleScenarios::left()), flow_context()->backend())),
        );
    }

    public function test_a_stop_reaches_the_left_rows(): void
    {
        $left = new StopRecordingBatches(
            array_to_rows([['k' => 1, 'l' => 'a']], ShuffleScenarios::leftSchema()),
            array_to_rows([['k' => 4, 'l' => 'd']], ShuffleScenarios::leftSchema()),
        );
        $rows = new BroadcastJoin(ShuffleScenarios::join(JoinType::inner), 'broadcast-r', $this->storage)->process(
            $left->rows(),
            flow_context()->backend(),
        );
        $rows->current();
        $rows->send(Signal::STOP);

        static::assertFalse($rows->valid());
        static::assertTrue($left->stopped);
        static::assertSame(1, $left->read);
    }

    public function test_bind_outputs_the_joined_schema_and_streams(): void
    {
        $join = new BroadcastJoin(ShuffleScenarios::join(JoinType::left), 'broadcast-r', $this->storage);

        static::assertEquals(
            ShuffleScenarios::join(JoinType::left)->bind(
                ShuffleScenarios::leftSchema(),
                ShuffleScenarios::rightSchema(),
            )->output,
            $join->bind(ShuffleScenarios::leftSchema())->output,
        );
        static::assertSame($join, $join->bind(ShuffleScenarios::leftSchema())->step);
        static::assertFalse($join->breaks());
    }

    public function test_bind_is_refused_while_the_right_side_is_unbound(): void
    {
        $this->expectException(InvalidLogicException::class);

        new BroadcastJoin(
            HashJoinMother::resident(join_on(['k' => 'k'], 'r_'), JoinType::inner),
            'broadcast-r',
            $this->storage,
        )->bind(ShuffleScenarios::leftSchema());
    }
}
