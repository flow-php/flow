<?php

declare(strict_types=1);

namespace Flow\Website\StaticSourceProvider;

use Flow\Website\Service\Documentation\ApiReference;
use NorbertTech\StaticContentGeneratorBundle\Content\Source;
use NorbertTech\StaticContentGeneratorBundle\Content\SourceProvider;

use function array_map;
use function explode;
use function str_starts_with;
use function substr;

final readonly class ApiReferenceProvider implements SourceProvider
{
    public function __construct(
        private ApiReference $apiReference,
    ) {}

    public function all(): array
    {
        return array_map(static fn(string $page): Source => match (true) {
            str_starts_with($page, 'type/') => new Source('documentation_api_type', ['slug' => substr($page, 5)]),
            str_starts_with($page, 'namespace/') => new Source('documentation_api_namespace', ['slug' => substr(
                $page,
                10,
            )]),
            str_starts_with($page, 'package/') => new Source('documentation_api_package', [
                'vendor' => explode('/', $page)[1],
                'name' => explode('/', $page)[2],
            ]),
            default => new Source('documentation_api_hub'),
        }, $this->apiReference->pages());
    }
}
