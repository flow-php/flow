<?php

declare(strict_types=1);

namespace Flow\Website\Service\Manifest;

use RuntimeException;

use function dirname;
use function file_get_contents;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function is_file;
use function is_string;
use function json_decode;
use function sprintf;

final class Manifest
{
    /** @var null|array<string, array<string, mixed>> */
    private ?array $byName = null;

    public function __construct(
        private readonly string $manifestPath,
    ) {}

    /**
     * @return array<string, array<string, mixed>>
     */
    public function all(): array
    {
        return $this->load();
    }

    /**
     * @return null|array<string, mixed>
     */
    public function byName(string $packageName): ?array
    {
        return $this->load()[$packageName] ?? null;
    }

    public function description(string $packageName): ?string
    {
        $path = type_optional(type_string())->assert($this->byName($packageName)['path'] ?? null);

        if ($path === null) {
            return null;
        }

        $composerPath = dirname($this->manifestPath) . '/' . $path . '/composer.json';

        if (!is_file($composerPath)) {
            return null;
        }

        $composer = type_map(type_string(), type_mixed())->assert(json_decode(
            type_string()->assert(file_get_contents($composerPath)),
            true,
            512,
            JSON_THROW_ON_ERROR,
        ));

        return type_optional(type_string())->assert($composer['description'] ?? null);
    }

    /**
     * @return array<string, array<string, mixed>>
     */
    private function load(): array
    {
        if ($this->byName !== null) {
            return $this->byName;
        }

        if (!is_file($this->manifestPath)) {
            throw new RuntimeException(sprintf('Flow manifest not found at "%s".', $this->manifestPath));
        }

        $raw = file_get_contents($this->manifestPath);

        if ($raw === false) {
            throw new RuntimeException(sprintf('Failed to read Flow manifest at "%s".', $this->manifestPath));
        }

        /** @var array{packages?: list<array<string, mixed>>} $decoded */
        $decoded = json_decode($raw, true, flags: JSON_THROW_ON_ERROR);

        $byName = [];

        foreach ($decoded['packages'] ?? [] as $package) {
            if (!isset($package['name']) || !is_string($package['name'])) {
                continue;
            }
            $byName[$package['name']] = $package;
        }

        return $this->byName = $byName;
    }
}
