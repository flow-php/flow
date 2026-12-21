<?php

declare(strict_types=1);

namespace Flow\Documentation\Models;

use Flow\ETL\Functions\ScalarFunctionChain;
use Roave\BetterReflection\Reflection\ReflectionFunction;
use Roave\BetterReflection\Reflection\ReflectionIntersectionType;
use Roave\BetterReflection\Reflection\ReflectionNamedType;
use Roave\BetterReflection\Reflection\ReflectionType;
use Roave\BetterReflection\Reflection\ReflectionUnionType;
use Symfony\Component\String\Slugger\AsciiSlugger;

use function base64_encode;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function in_array;

final readonly class FunctionModel
{
    public function __construct(
        public string $repositoryPath,
        public int|false $startLineInFile,
        public string $slug,
        public string $name,
        public string $namespace,
        public ParametersModel $parameters,
        public TypesModel $returnType,
        public AttributesModel $attributes,
        public bool $scalarFunctionChain,
        public ?string $docComment = null,
    ) {}

    /**
     * @param array<string, mixed> $data
     */
    public static function fromArray(array $data): self
    {
        $data = type_structure([
            'repository_path' => type_string(),
            'start_line_in_file' => type_integer(),
            'slug' => type_string(),
            'name' => type_string(),
            'namespace' => type_string(),
            'parameters' => type_array(),
            'return_type' => type_array(),
            'attributes' => type_array(),
            'scalar_function_chain' => type_boolean(),
            'doc_comment' => type_optional(type_string()),
        ])->assert($data);

        /** @var array<array<string, mixed>> $parameters */
        $parameters = $data['parameters'];
        /** @var array<array<string, mixed>> $returnType */
        $returnType = $data['return_type'];
        /** @var array<array<string, mixed>> $attributes */
        $attributes = $data['attributes'];

        return new self(
            $data['repository_path'],
            $data['start_line_in_file'],
            $data['slug'],
            $data['name'],
            $data['namespace'],
            ParametersModel::fromArray($parameters),
            TypesModel::fromArray($returnType),
            AttributesModel::fromArray($attributes),
            $data['scalar_function_chain'],
            $data['doc_comment'],
        );
    }

    public static function fromReflection(string $relativePath, ReflectionFunction $reflectionFunction): self
    {
        $returnTypeReflection = $reflectionFunction->getReturnType() ?? $reflectionFunction->getTentativeReturnType();
        $docComment = $reflectionFunction->getDocComment();

        return new self(
            $relativePath,
            $reflectionFunction->getStartLine(),
            new AsciiSlugger()
                ->slug($reflectionFunction->getShortName())
                ->lower()
                ->toString(),
            $reflectionFunction->getShortName(),
            (string) $reflectionFunction->getNamespaceName(),
            ParametersModel::fromFunctionReflection($reflectionFunction),
            $returnTypeReflection !== null ? TypesModel::fromReflection($returnTypeReflection) : new TypesModel([]),
            AttributesModel::fromReflection($reflectionFunction),
            $returnTypeReflection !== null && self::isScalarFunctionChain($returnTypeReflection),
            $docComment !== null ? base64_encode($docComment) : null,
        );
    }

    /**
     * @return array<string, mixed>
     */
    public function normalize(): array
    {
        return [
            'id' => '\\' . ltrim($this->namespace . '\\' . $this->name, '\\') . '()',
            'repository_path' => $this->repositoryPath,
            'start_line_in_file' => $this->startLineInFile,
            'slug' => $this->slug,
            'name' => $this->name,
            'namespace' => $this->namespace,
            'parameters' => $this->parameters->normalize(),
            'return_type' => $this->returnType->normalize(),
            'attributes' => $this->attributes->normalize(),
            'scalar_function_chain' => $this->scalarFunctionChain,
            'doc_comment' => $this->docComment,
        ];
    }

    private static function isScalarFunctionChain(ReflectionType $reflectionType): bool
    {
        if ($reflectionType instanceof ReflectionNamedType) {
            if ($reflectionType->isBuiltin()) {
                return false;
            }

            return in_array(ScalarFunctionChain::class, $reflectionType->getClass()->getTraitNames(), true);
        }

        if ($reflectionType instanceof ReflectionUnionType || $reflectionType instanceof ReflectionIntersectionType) {
            foreach ($reflectionType->getTypes() as $type) {
                if (self::isScalarFunctionChain($type)) {
                    return true;
                }
            }
        }

        return false;
    }
}
