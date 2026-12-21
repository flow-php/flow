<?php

declare(strict_types=1);

namespace Flow\Documentation\Models;

use function array_map;

final readonly class ClassModel
{
    /**
     * @param 'class'|'enum'|'interface'|'trait' $kind
     * @param list<string> $interfaces
     * @param list<string> $traits
     * @param list<MethodModel> $methods instance methods declared in this type only
     * @param list<MethodModel> $staticMethods static methods declared in this type only
     * @param list<PropertyModel> $properties
     * @param list<ConstantModel> $constants
     * @param list<ConstantModel> $cases
     * @param list<array{name: string, declaring_class: string}> $inheritedMethods
     */
    public function __construct(
        public string $name,
        public string $repositoryPath,
        public string $kind,
        public bool $abstract,
        public bool $final,
        public bool $readonly,
        public ?string $parent,
        public array $interfaces,
        public array $traits,
        public ?int $line,
        public array $methods,
        public array $staticMethods,
        public array $properties,
        public array $constants,
        public array $cases,
        public array $inheritedMethods,
        public ?string $docComment,
    ) {}

    /**
     * @return array<string, mixed>
     */
    public function normalize(): array
    {
        $id = '\\' . $this->name;
        $member = static fn(string $memberId, array $normalized): array => [
            'id' => $id . '::' . $memberId,
            ...$normalized,
        ];

        return [
            'id' => $id,
            'name' => $this->name,
            'repository_path' => $this->repositoryPath,
            'kind' => $this->kind,
            'abstract' => $this->abstract,
            'final' => $this->final,
            'readonly' => $this->readonly,
            'parent' => $this->parent,
            'interfaces' => $this->interfaces,
            'traits' => $this->traits,
            'line' => $this->line,
            'methods' => array_map(static fn(MethodModel $method): array => $member(
                $method->name . '()',
                $method->normalize(),
            ), $this->methods),
            'static_methods' => array_map(static fn(MethodModel $method): array => $member(
                $method->name . '()',
                $method->normalize(),
            ), $this->staticMethods),
            'properties' => array_map(static fn(PropertyModel $property): array => $member(
                '$' . $property->name,
                $property->normalize(),
            ), $this->properties),
            'constants' => array_map(static fn(ConstantModel $constant): array => $member(
                $constant->name,
                $constant->normalize(),
            ), $this->constants),
            'cases' => array_map(static fn(ConstantModel $case): array => $member(
                $case->name,
                $case->normalize(),
            ), $this->cases),
            'inherited_methods' => $this->inheritedMethods,
            'doc_comment' => $this->docComment,
        ];
    }
}
