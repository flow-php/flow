<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Shuffle;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Runtime\Executor\OutputHasher;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\DigestedCount;
use Flow\ETL\Runtime\Task\HandBack;
use Flow\ETL\Runtime\Task\TaskOutput;
use Flow\ETL\Storage\FilesystemRowsStorage;
use SensitiveParameter;

final readonly class SingleRouting implements Routing
{
    private function __construct(
        private TaskOutput $handBack,
    ) {}

    public static function counts(): self
    {
        return new self(new HandBack(null));
    }

    public static function digest(OutputHasher $hasher): self
    {
        return new self(new DigestedCount($hasher));
    }

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self($rebuild->of($data['hand_back'] ?? null, TaskOutput::class));
    }

    public function bucketsToRemove(BucketNames $names): array
    {
        return [];
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, ['hand_back' => $this->handBack]);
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
        return $this->handBack;
    }
}
