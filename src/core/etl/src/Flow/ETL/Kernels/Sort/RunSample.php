<?php

declare(strict_types=1);

namespace Flow\ETL\Kernels\Sort;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;

use function count;

final class RunSample
{
    /**
     * @var list<Rows> one key row each
     */
    private array $kept = [];

    private int $seen = 0;

    private int $stride = 1;

    /**
     * @param int<1, max> $size
     * @param list<string> $keyColumns
     */
    public function __construct(
        private readonly int $size,
        private readonly array $keyColumns,
        private readonly Backend $backend,
    ) {
        // @mago-ignore analysis:no-value
        // @mago-ignore analysis:docblock-type-contradiction,redundant-condition-given-docblock-type
        if ($this->size < 1) {
            throw new InvalidArgumentException('A run sample keeps at least one row, given: ' . $this->size);
        }
    }

    public function add(Rows $sorted): void
    {
        $keys = $sorted->select(...$this->keyColumns);

        for ($index = 0, $count = $keys->count(); $index < $count; $index++) {
            if (($this->seen % $this->stride) === 0) {
                $this->kept[] = $keys->slice($index, 1);
            }

            $this->seen++;

            if (count($this->kept) > (2 * $this->size)) {
                $thinned = [];

                foreach ($this->kept as $position => $row) {
                    if (($position % 2) === 0) {
                        $thinned[] = $row;
                    }
                }

                $this->kept = $thinned;
                $this->stride *= 2;
            }
        }
    }

    public function count(): int
    {
        return count($this->kept);
    }

    public function rows(): Rows
    {
        return $this->kept === []
            ? Rows::empty(new Schema(), $this->backend)
            : Rows::concat($this->kept[0]->schema(), $this->backend, ...$this->kept);
    }
}
