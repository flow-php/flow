<?php

declare(strict_types=1);

namespace Flow\Website\Model\Documentation;

use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_string;
use function ltrim;

final readonly class DSLDefinition
{
    /**
     * @param array<array-key, mixed> $data
     */
    public function __construct(
        private array $data,
    ) {}

    /**
     * @return array<array-key, mixed>
     */
    public function data(): array
    {
        return $this->data;
    }

    public function githubUrl(string $version = '1.x'): string
    {
        $startLineInFile = type_integer()->assert($this->data['start_line_in_file']);
        $startLine = $startLineInFile > 0 ? '#L' . $startLineInFile : '';

        return (
            'https://github.com/flow-php/flow/blob/'
            . $version
            . '/'
            . ltrim(type_string()->assert($this->data['repository_path']), '/')
            . $startLine
        );
    }

    public function name(): string
    {
        return type_string()->assert($this->data['name']);
    }

    public function path(): string
    {
        return type_string()->assert($this->data['repository_path']) . '/' . type_string()->assert($this->data['name']);
    }

    public function toString(): string
    {
        return new Signature($this->data)->toString();
    }

    public function type(): ?Type
    {
        foreach (type_list(type_map(type_string(), type_mixed()))->assert($this->data['attributes']) as $attribute) {
            if ($attribute['name'] === 'DocumentationDSL') {
                foreach (type_map(type_string(), type_string())->assert(
                    $attribute['arguments'],
                ) as $name => $argument) {
                    if ($name === 'type') {
                        return Type::fromName($argument);
                    }
                }
            }
        }

        return null;
    }
}
