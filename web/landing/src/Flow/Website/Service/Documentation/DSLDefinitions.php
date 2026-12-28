<?php

declare(strict_types=1);

namespace Flow\Website\Service\Documentation;

use Flow\Website\Model\Documentation\DSLDefinition;
use Flow\Website\Model\Documentation\Type;

use function array_map;
use function count;
use function file_get_contents;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_string;
use function in_array;
use function json_decode;
use function rtrim;
use function str_starts_with;
use function strnatcasecmp;
use function usort;

final readonly class DSLDefinitions
{
    /**
     * @param array<array<array-key, mixed>> $definitions
     */
    private function __construct(
        private array $definitions,
    ) {}

    public static function fromJson(string $definitionsPath): self
    {
        return new self(
            type_list(type_map(type_string(), type_mixed()))
                ->assert(json_decode(
                    type_string()->assert(file_get_contents($definitionsPath)),
                    true,
                    512,
                    JSON_THROW_ON_ERROR,
                )),
        );
    }

    /**
     * @return list<DSLDefinition>
     */
    public function all(): array
    {
        $definitions = array_map(static fn(array $data) => new DSLDefinition($data), $this->definitions);

        usort($definitions, static fn(DSLDefinition $a, DSLDefinition $b) => strnatcasecmp($a->name(), $b->name()));

        return $definitions;
    }

    public function count(): int
    {
        return count($this->definitions);
    }

    public function fromPackagePath(string $packagePath): self
    {
        $definitions = [];

        foreach ($this->all() as $definition) {
            if (
                str_starts_with(
                    type_string()->assert($definition->data()['repository_path']),
                    rtrim($packagePath, '/') . '/',
                )
            ) {
                $definitions[] = $definition->data();
            }
        }

        return new self($definitions);
    }

    public function inNamespace(string $namespace): self
    {
        $definitions = [];

        foreach ($this->all() as $definition) {
            if ($definition->data()['namespace'] === $namespace) {
                $definitions[] = $definition->data();
            }
        }

        return new self($definitions);
    }

    public function onlyType(?Type $type): self
    {
        $definitions = [];

        foreach ($this->all() as $definition) {
            if ($definition->type() === $type) {
                $definitions[] = $definition->data();
            }
        }

        return new self($definitions);
    }

    /**
     * @return list<Type>
     */
    public function types(): array
    {
        $types = [];

        foreach ($this->all() as $definition) {
            $type = $definition->type();

            if ($type !== null && !in_array($type, $types, true)) {
                $types[] = $type;
            }
        }

        usort($types, static fn(Type $a, Type $b) => $a->priority() <=> $b->priority());

        return $types;
    }
}
