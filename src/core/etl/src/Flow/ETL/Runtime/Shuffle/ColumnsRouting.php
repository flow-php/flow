<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Shuffle;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\HandBack;
use Flow\ETL\Runtime\Task\TaskOutput;
use Flow\ETL\Storage\FilesystemRowsStorage;
use SensitiveParameter;

final readonly class ColumnsRouting implements Routing
{
    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self();
    }

    public function bucketsToRemove(BucketNames $names): array
    {
        return [];
    }

    public function describe(): ?Description
    {
        return new Description(self::class, []);
    }

    public function handsBack(): bool
    {
        return true;
    }

    public function inputs(
        array $written,
        int $partitions,
        BucketNames $names,
        FilesystemRowsStorage $storage,
        FlowContext $context,
        ?HashJoin $join = null,
    ): array {
        return [];
    }

    public function output(BucketNames $names, int $partitions, int $splits, int $split): TaskOutput
    {
        return new HandBack($names->read() . '-' . $split);
    }
}
