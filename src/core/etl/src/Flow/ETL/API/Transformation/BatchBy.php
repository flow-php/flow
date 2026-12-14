<?php

declare(strict_types=1);

namespace Flow\ETL\API\Transformation;

use Flow\ETL\API\DataFrame;
use Flow\ETL\API\Transformation;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\Reference\Reference;
use NoDiscard;

final readonly class BatchBy implements Transformation
{
    /**
     * @param null|int<1, max> $minSize
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        private string|Reference $column,
        private ?int $minSize = null,
    ) {
        // @mago-ignore analysis:invalid-operand,redundant-condition-given-docblock-type,redundant-condition-given-docblock-type,docblock-type-contradiction
        if ($this->minSize !== null && $this->minSize <= 0) {
            throw new InvalidArgumentException('Minimum batch size must be greater than 0, given: ' . $this->minSize);
        }
    }

    #[NoDiscard]
    public function __invoke(DataFrame $dataFrame): DataFrame
    {
        return $dataFrame->batchBy($this->column, $this->minSize);
    }
}
