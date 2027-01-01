<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use JsonException;
use SensitiveParameter;

/**
 * @import-type DeclaredSetting from Description
 */
final readonly class Task
{
    public const int FORMAT = 2;

    /**
     * @param bool $sensitive may only cross a ciphered exchange
     * @param list<string> $extensions
     * @param array<string, DeclaredSetting> $settings
     */
    public function __construct(
        #[SensitiveParameter]
        public string $envelope,
        public int $index,
        public bool $sensitive,
        public array $extensions = [],
        public array $settings = [],
    ) {}

    /**
     * @throws InvalidArgumentException
     * @throws JsonException
     */
    public static function of(TaskHandler $handler, int $index): self
    {
        if ($index < 0) {
            throw new InvalidArgumentException('Task index must not be negative, given: ' . $index);
        }

        $description = $handler->describe() ?? throw new InvalidArgumentException($handler::class
        . ' cannot be described, so it cannot run in a worker');

        return new self(
            Json::encode(['format' => self::FORMAT, 'index' => $index, 'handler' => $description->normalize()]),
            $index,
            $description->sensitive(),
            $description->extensions(),
            $description->settings(),
        );
    }
}
