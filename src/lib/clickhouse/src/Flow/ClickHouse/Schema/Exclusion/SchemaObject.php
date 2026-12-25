<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Exclusion;

final readonly class SchemaObject
{
    /**
     * @param null|string $database null for a function, which belongs to no database
     */
    public function __construct(
        public SchemaObjectType $type,
        public string $name,
        public ?string $database = null,
    ) {}
}
