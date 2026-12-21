<?php

declare(strict_types=1);

namespace Flow\Documentation\Models;

use Roave\BetterReflection\Reflection\ReflectionMethod;

use function base64_encode;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final readonly class MethodModel
{
    public function __construct(
        public string $name,
        public ParametersModel $parameters,
        public TypesModel $returnType,
        public ?string $docComment,
        public ?int $line,
        public bool $abstract,
        public bool $final,
    ) {}

    /**
     * @param array<string, mixed> $data
     */
    public static function fromArray(array $data): self
    {
        $data = type_structure([
            'name' => type_string(),
            'parameters' => type_array(),
            'return_type' => type_array(),
            'doc_comment' => type_optional(type_string()),
            'line' => type_optional(type_integer()),
            'abstract' => type_boolean(),
            'final' => type_boolean(),
        ])->assert($data);

        /** @var array<array<string, mixed>> $parameters */
        $parameters = $data['parameters'];
        /** @var array<array<string, mixed>> $returnType */
        $returnType = $data['return_type'];

        return new self(
            $data['name'],
            ParametersModel::fromArray($parameters),
            TypesModel::fromArray($returnType),
            $data['doc_comment'],
            $data['line'],
            $data['abstract'],
            $data['final'],
        );
    }

    public static function fromReflection(ReflectionMethod $reflectionMethod): self
    {
        $returnTypeReflection = $reflectionMethod->getReturnType() ?? $reflectionMethod->getTentativeReturnType();
        $docComment = $reflectionMethod->getDocComment();

        return new self(
            $reflectionMethod->getShortName(),
            ParametersModel::fromMethodReflection($reflectionMethod),
            $returnTypeReflection !== null ? TypesModel::fromReflection($returnTypeReflection) : new TypesModel([]),
            $docComment !== null ? base64_encode($docComment) : null,
            $reflectionMethod->isInternal() ? null : $reflectionMethod->getStartLine(),
            $reflectionMethod->isAbstract(),
            $reflectionMethod->isFinal(),
        );
    }

    /**
     * @return list<TypeModel>
     */
    public function referencedTypes(): array
    {
        return [...$this->returnType->types, ...$this->parameters->types()];
    }

    /**
     * @return array<string, mixed>
     */
    public function normalize(): array
    {
        return [
            'name' => $this->name,
            'parameters' => $this->parameters->normalize(),
            'return_type' => $this->returnType->normalize(),
            'doc_comment' => $this->docComment,
            'line' => $this->line,
            'abstract' => $this->abstract,
            'final' => $this->final,
        ];
    }
}
