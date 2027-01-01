<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Sniff;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Inference\Sniffer;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\TaskHandler;
use Flow\ETL\Runtime\Worker\WorkerContext;
use SensitiveParameter;

use function Flow\Types\DSL\type_array;

final readonly class SniffTask implements TaskHandler
{
    public function __construct(
        private Sniffer&Describable $sniffer,
        private Progress $progress = new VoidProgress(),
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        $sniffer = $rebuild->object(
            Description::fromArray(type_array()->assert($data['sniffer'] ?? null)),
            Sniffer::class,
        );

        if (!$sniffer instanceof Describable) {
            throw new InvalidArgumentException($sniffer::class . ' is not Describable');
        }

        return new self($sniffer, $rebuild->progress(StageName::infer, $data['progress'] ?? null));
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, [
            'sniffer' => $this->sniffer,
            'progress' => $this->progress instanceof Describable ? $this->progress : new VoidProgress(),
        ]);
    }

    public function handle(FlowContext $context, WorkerContext $launch): array
    {
        try {
            $sample = $this->sniffer->sniff(0, null, $this->progress)->normalize();
            $this->progress->done();

            return ['sample' => $sample];
        } finally {
            $this->sniffer->close();
        }
    }
}
