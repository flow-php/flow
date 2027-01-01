<?php

declare(strict_types=1);

namespace Flow\ETL\Operators\Join;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidLogicException;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Kernels\HashJoin\JoinSide;
use Flow\ETL\Kernels\HashJoin\NullKeyFilter;
use Flow\ETL\Operators\BoundStep;
use Flow\ETL\Operators\Processor;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Join\Side;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Generator;
use SensitiveParameter;

use function Flow\Types\DSL\type_string;

final readonly class BroadcastJoin implements Processor
{
    public function __construct(
        private HashJoin $join,
        private string $bucket,
        private FilesystemRowsStorage $storage,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(
            $rebuild->of($data['join'] ?? null, HashJoin::class),
            type_string()->assert($data['bucket'] ?? null),
            $rebuild->of($data['storage'] ?? null, FilesystemRowsStorage::class),
        );
    }

    /**
     * @throws InvalidLogicException while the join's right side is unbound
     */
    public function bind(Schema $input): BoundStep
    {
        return new BoundStep(
            $this,
            $this->join->bind(
                $input,
                $this->join->rightSchema() ?? throw InvalidLogicException::because(
                    'A broadcast join needs the bound right schema',
                ),
            )->output,
        );
    }

    public function breaks(): bool
    {
        return false;
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, [
            'join' => $this->join,
            'bucket' => $this->bucket,
            'storage' => $this->storage,
        ]);
    }

    /**
     * @param Generator<Rows> $rows
     *
     * @return Generator<int, Rows, null|Signal, void>
     */
    public function process(Generator $rows, Backend $backend): Generator
    {
        $keys = $this->join->expression->keys();
        $left = $keys !== null && $this->join->type->dropsNullKeys(Side::left)
            ? new NullKeyFilter($keys->left)->rows($rows)
            : $rows;
        yield from $this->join->joined(
            $backend,
            JoinSide::of($left, $this->join->leftSchema()),
            JoinSide::of($this->storage->get($this->bucket), $this->join->rightSchema()),
        );
    }
}
