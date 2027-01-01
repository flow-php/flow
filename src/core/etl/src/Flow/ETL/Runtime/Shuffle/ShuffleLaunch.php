<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Shuffle;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\IO\Loader;
use Flow\ETL\Operators\Processor;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Operators\Transformer\LimitTransformer;
use Flow\ETL\Planning\Physical\BranchPipeline;
use Flow\ETL\Planning\Physical\JoinStep;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Planning\Physical\TransactionGroup;

final readonly class ShuffleLaunch
{
    /**
     * @param null|Shuffle $shuffle null only for a join that can only broadcast
     *
     * @throws InvalidArgumentException when the launch neither shuffles nor joins
     */
    public function __construct(
        public ?Shuffle $shuffle,
        public PipelineSteps $steps,
        public ?LimitTransformer $localLimit,
        public ?JoinStep $join = null,
    ) {
        if ($shuffle === null && $join === null) {
            throw InvalidArgumentException::because('A shuffle launch shuffles or joins');
        }
    }

    /**
     * @return list<JoinStep|Loader|Processor|BranchPipeline|TransactionGroup|Transformer>
     */
    public function shipped(): array
    {
        return $this->localLimit === null ? $this->steps->steps : [...$this->steps->steps, $this->localLimit];
    }
}
