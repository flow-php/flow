<?php

declare(strict_types=1);

namespace Flow\Documentation\Models;

use Roave\BetterReflection\Reflection\ReflectionProperty;

use function base64_encode;

final readonly class PropertyModel
{
    public function __construct(
        public string $name,
        public TypesModel $type,
        public bool $readonly,
        public bool $static,
        public ?string $docComment,
    ) {}

    public static function fromReflection(ReflectionProperty $reflectionProperty): self
    {
        $reflectionType = $reflectionProperty->getType();
        $docComment = $reflectionProperty->getDocComment();

        return new self(
            $reflectionProperty->getName(),
            $reflectionType !== null ? TypesModel::fromReflection($reflectionType) : new TypesModel([]),
            $reflectionProperty->isReadOnly(),
            $reflectionProperty->isStatic(),
            $docComment !== null ? base64_encode($docComment) : null,
        );
    }

    /**
     * @return array<string, mixed>
     */
    public function normalize(): array
    {
        return [
            'name' => $this->name,
            'type' => $this->type->normalize(),
            'readonly' => $this->readonly,
            'static' => $this->static,
            'doc_comment' => $this->docComment,
        ];
    }
}
