<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\TaskHandler;
use Flow\ETL\Runtime\Worker\WorkerContext;
use SensitiveParameter;

use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;
use function get_loaded_extensions;
use function ini_get;

final readonly class WorkerRuntimeTask implements TaskHandler
{
    /**
     * @param list<string> $extensions
     * @param array<string, string> $settings
     */
    public function __construct(
        private array $extensions = [],
        private array $settings = [],
        private int $memoryShare = 1,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        $settings = [];

        foreach (type_map(type_string(), type_string())->assert($data['settings'] ?? null) as $name => $value) {
            $settings[(string) $name] = $value;
        }

        return new self(
            type_list(type_string())->assert($data['extensions'] ?? null),
            $settings,
            $rebuild->memoryShare,
        );
    }

    public function describe(): ?Description
    {
        return Description::compose(
            self::class,
            ['extensions' => $this->extensions, 'settings' => $this->settings],
            extensions: $this->extensions,
            settings: $this->settings,
        );
    }

    public function handle(FlowContext $context, WorkerContext $launch): array
    {
        return [
            'loaded' => get_loaded_extensions(),
            'timezone' => ini_get('date.timezone'),
            'post_max_size' => ini_get('post_max_size'),
            'default_socket_timeout' => ini_get('default_socket_timeout'),
            'backend' => $context->backend()::class,
            'error_handler' => $context->errorHandler()::class,
            'memory_share' => $this->memoryShare,
        ];
    }
}
