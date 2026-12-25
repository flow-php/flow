<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Exclusion;

final readonly class ScopedExclusionPolicy implements ExclusionPolicy
{
    public function __construct(
        private ExclusionPolicy $inner,
        private ?SchemaObjectType $type = null,
        private ?string $database = null,
    ) {}

    public function exclude(SchemaObject $object): bool
    {
        if ($this->type !== null && $object->type !== $this->type) {
            return false;
        }

        if ($this->database !== null && $object->database !== $this->database) {
            return false;
        }

        return $this->inner->exclude($object);
    }
}
