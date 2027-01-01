<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Shuffle;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Operators\Transformer\LimitTransformer;
use Flow\ETL\Operators\Transformer\RenameColumnTransformer;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Runtime\Shuffle\HashRouting;
use Flow\ETL\Runtime\Shuffle\Shuffle;
use Flow\ETL\Runtime\Shuffle\ShuffleLaunch;
use Flow\ETL\Tests\Unit\Runtime\Read\ParallelReadTest;
use Flow\ETL\Values\Join\JoinType;
use PHPUnit\Framework\TestCase;

final class ShuffleLaunchTest extends TestCase
{
    public function test_a_launch_that_neither_shuffles_nor_joins_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('A shuffle launch shuffles or joins');

        new ShuffleLaunch(null, new PipelineSteps(), null);
    }

    public function test_a_shuffle_alone_launches(): void
    {
        $shuffle = new Shuffle(HashRouting::left(['k']));

        $launch = new ShuffleLaunch($shuffle, new PipelineSteps(), null);

        static::assertSame($shuffle, $launch->shuffle);
        static::assertNull($launch->join);
    }

    public function test_a_join_alone_launches(): void
    {
        $join = ParallelReadTest::join(JoinType::left);

        $launch = new ShuffleLaunch(null, new PipelineSteps(), null, $join);

        static::assertNull($launch->shuffle);
        static::assertSame($join, $launch->join);
    }

    public function test_shipped_is_the_steps_after_the_shuffle_then_the_local_copy(): void
    {
        $steps = new PipelineSteps([new RenameColumnTransformer('r_r', 'name')]);
        $localLimit = new LimitTransformer(3);

        static::assertSame(
            $steps->steps,
            new ShuffleLaunch(null, $steps, null, ParallelReadTest::join(JoinType::left))->shipped(),
        );
        static::assertSame(
            [...$steps->steps, $localLimit],
            new ShuffleLaunch(new Shuffle(HashRouting::left(['k'])), $steps, $localLimit)->shipped(),
        );
    }

    public function test_shipped_keeps_every_step_before_the_local_copy(): void
    {
        $rename = new RenameColumnTransformer('r_r', 'name');
        $second = new RenameColumnTransformer('name', 'label');
        $localLimit = new LimitTransformer(3);

        static::assertSame(
            [$rename, $second, $localLimit],
            new ShuffleLaunch(
                new Shuffle(HashRouting::left(['k'])),
                new PipelineSteps([$rename, $second]),
                $localLimit,
            )->shipped(),
        );
    }
}
