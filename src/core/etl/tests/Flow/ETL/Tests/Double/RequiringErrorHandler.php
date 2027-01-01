<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Runtime\ErrorHandler;
use Flow\ETL\Runtime\ErrorHandler\ExtractionAction;
use Flow\ETL\Runtime\ErrorHandler\ExtractionError;
use Flow\ETL\Runtime\ErrorHandler\LoadingAction;
use Flow\ETL\Runtime\ErrorHandler\LoadingError;
use Flow\ETL\Runtime\ErrorHandler\TransformationAction;
use Flow\ETL\Runtime\ErrorHandler\TransformationError;
use SensitiveParameter;

use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;

final readonly class RequiringErrorHandler implements ErrorHandler
{
    /**
     * @param list<string> $extensions
     * @param array<string, string> $settings
     */
    public function __construct(
        private array $extensions = [],
        private array $settings = [],
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        $settings = [];

        foreach (type_map(type_string(), type_string())->assert($data['settings'] ?? null) as $name => $value) {
            $settings[(string) $name] = $value;
        }

        return new self(type_list(type_string())->assert($data['extensions'] ?? null), $settings);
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

    public function onExtraction(ExtractionError $error): ExtractionAction
    {
        return ExtractionAction::propagate;
    }

    public function onLoading(LoadingError $error): LoadingAction
    {
        return LoadingAction::propagate;
    }

    public function onTransformation(TransformationError $error): TransformationAction
    {
        return TransformationAction::propagate;
    }
}
