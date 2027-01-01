<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Shuffle;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Hash\HashAlgorithm;
use Flow\ETL\Runtime\Executor\PartitionedOutputHasher;
use Flow\ETL\Runtime\Executor\WholeOutputHasher;
use Flow\ETL\Runtime\Shuffle\BucketNames;
use Flow\ETL\Runtime\Shuffle\SingleRouting;
use Flow\ETL\Runtime\Task\DigestedCount;
use Flow\ETL\Runtime\Task\HandBack;
use Flow\ETL\Tests\Context\ShuffleScenarios;
use Flow\ETL\Tests\FlowTestCase;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\refs;

final class SingleRoutingTest extends FlowTestCase
{
    public function test_output_hands_only_the_count_back_when_the_rows_do_not_cross(): void
    {
        static::assertEquals(new HandBack(null), SingleRouting::counts()->output(new BucketNames('r'), 4, 2, 1));
    }

    public function test_output_hands_the_count_and_the_hash_back_when_the_run_hashes_its_output(): void
    {
        static::assertEquals(
            new DigestedCount(new PartitionedOutputHasher(refs(ref('country')), HashAlgorithm::xxh128)),
            SingleRouting::digest(new PartitionedOutputHasher(refs(ref('country')), HashAlgorithm::xxh128))->output(
                new BucketNames('r'),
                4,
                2,
                1,
            ),
        );
    }

    public static function routings(): Generator
    {
        yield 'counts' => [SingleRouting::counts()];
        yield 'whole digest' => [SingleRouting::digest(new WholeOutputHasher(HashAlgorithm::xxh128))];
        yield 'partitioned digest' => [
            SingleRouting::digest(
                new PartitionedOutputHasher(refs(ref('date'), ref('country')), HashAlgorithm::xxh128),
            ),
        ];
    }

    #[DataProvider('routings')]
    public function test_describe_round_trips(SingleRouting $routing): void
    {
        static::assertEquals($routing, new Rebuild()->of($routing->describe()?->normalize(), SingleRouting::class));
    }

    public function test_inputs_are_empty(): void
    {
        static::assertSame(
            [],
            SingleRouting::counts()->inputs(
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
        static::assertTrue(SingleRouting::counts()->handsBack());
        static::assertSame([], SingleRouting::counts()->bucketsToRemove(new BucketNames('r')));
    }

    public function test_every_split_hands_back_the_same_output(): void
    {
        $routing = SingleRouting::digest(new WholeOutputHasher(HashAlgorithm::xxh128));

        static::assertSame([], $routing->output(new BucketNames('r'), 3, 3, 0)->ids());
        static::assertEquals(
            $routing->output(new BucketNames('r'), 3, 3, 0),
            $routing->output(new BucketNames('r'), 3, 3, 2),
        );
    }
}
