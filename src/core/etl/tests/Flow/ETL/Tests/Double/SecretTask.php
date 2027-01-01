<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\TaskHandler;
use Flow\ETL\Runtime\Worker\WorkerContext;
use SensitiveParameter;

use function Flow\Types\DSL\type_string;
use function strlen;

final readonly class SecretTask implements TaskHandler
{
    public function __construct(
        #[SensitiveParameter]
        private string $token,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(type_string()->assert($data['token'] ?? null));
    }

    public function describe(): Description
    {
        return new Description(self::class, ['token' => $this->token], secret: true);
    }

    public function handle(FlowContext $context, WorkerContext $launch): array
    {
        return ['length' => strlen($this->token)];
    }
}
