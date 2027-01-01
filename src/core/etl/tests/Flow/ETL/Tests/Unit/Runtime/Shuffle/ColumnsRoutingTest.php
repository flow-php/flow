<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Shuffle;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Runtime\Shuffle\BucketNames;
use Flow\ETL\Runtime\Shuffle\ColumnsRouting;
use Flow\ETL\Runtime\Task\HandBack;
use Flow\ETL\Tests\Context\ShuffleScenarios;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\flow_context;

final class ColumnsRoutingTest extends FlowTestCase
{
    public function test_output_hands_the_rows_back_through_the_read_bucket(): void
    {
        static::assertEquals(new HandBack('read-r-1'), new ColumnsRouting()->output(new BucketNames('r'), 4, 2, 1));
    }

    public function test_every_split_hands_back_through_its_own_bucket(): void
    {
        $routing = new ColumnsRouting();

        static::assertSame(['read-r-0'], $routing->output(new BucketNames('r'), 3, 3, 0)->ids());
        static::assertSame(['read-r-1'], $routing->output(new BucketNames('r'), 3, 3, 1)->ids());
        static::assertSame(['read-r-2'], $routing->output(new BucketNames('r'), 3, 3, 2)->ids());
    }

    public function test_describe_round_trips(): void
    {
        static::assertEquals(
            new ColumnsRouting(),
            new Rebuild()->of(new ColumnsRouting()->describe()?->normalize(), ColumnsRouting::class),
        );
    }

    public function test_inputs_are_empty(): void
    {
        static::assertSame(
            [],
            new ColumnsRouting()->inputs(
                [[0 => ShuffleScenarios::partitioned([0 => 3])]],
                4,
                new BucketNames('r'),
                ShuffleScenarios::storage(),
                flow_context(),
            ),
        );
    }

    public function test_it_hands_back_and_leaves_no_bucket_of_its_own(): void
    {
        static::assertTrue(new ColumnsRouting()->handsBack());
        static::assertSame([], new ColumnsRouting()->bucketsToRemove(new BucketNames('r')));
    }
}
