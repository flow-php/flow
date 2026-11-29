<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Planning\Physical;

use Flow\ETL\Planning\Physical\BranchPipeline;
use Flow\ETL\Planning\Physical\Pipeline;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Storage\Memory\ArrayMemory;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Schema;

use function Flow\ETL\DSL\to_memory;

final class BranchPipelineTest extends FlowTestCase
{
    public function test_a_branch_ending_in_two_writes_returns_both_in_order(): void
    {
        $first = to_memory(new ArrayMemory());
        $second = to_memory(new ArrayMemory());

        static::assertSame(
            [$first, $second],
            (new BranchPipeline(new Pipeline(0, null, new PipelineSteps([$first, $second])), new Schema()))->writes(),
        );
    }
}
