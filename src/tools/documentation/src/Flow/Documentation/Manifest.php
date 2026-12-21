<?php

declare(strict_types=1);

namespace Flow\Documentation;

use Flow\Documentation\Manifest\Package;
use Flow\Documentation\Manifest\Type;

use function array_map;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function json_decode;
use function str_starts_with;

use const JSON_THROW_ON_ERROR;

final readonly class Manifest
{
    /**
     * @var array<Package>
     */
    public array $packages;

    public function __construct(Package ...$packages)
    {
        $this->packages = $packages;
    }

    public function packageOf(string $repositoryPath): ?string
    {
        foreach ($this->packages as $package) {
            if ($package->apiRoot !== null && str_starts_with($repositoryPath, $package->path . '/src/')) {
                return $package->name;
            }
        }

        return null;
    }

    public static function fromJson(string $json): self
    {
        $data = type_array()->assert(json_decode($json, true, 512, JSON_THROW_ON_ERROR));
        $data['packages'] = type_array()->assert($data['packages']);

        return new self(...array_map(static function (mixed $package): Package {
            $package = type_array()->assert($package);
            $package['name'] = type_string()->assert($package['name']);
            $package['path'] = type_string()->assert($package['path']);

            $package['type'] = type_string()->assert($package['type']);
            $links = type_array()->assert($package['links'] ?? []);

            return new Package(
                $package['name'],
                $package['path'],
                Type::from($package['type']),
                type_optional(type_string())->assert($links['api'] ?? null),
            );
        }, $data['packages']));
    }
}
