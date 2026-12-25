<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Exclusion;

interface ExclusionPolicy
{
    public function exclude(SchemaObject $object): bool;
}
