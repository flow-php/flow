<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Exclusion;

final readonly class AnyExclusionPolicy implements ExclusionPolicy
{
    /**
     * @var array<ExclusionPolicy>
     */
    private array $policies;

    public function __construct(ExclusionPolicy ...$policies)
    {
        $this->policies = $policies;
    }

    public function exclude(SchemaObject $object): bool
    {
        foreach ($this->policies as $policy) {
            if ($policy->exclude($object)) {
                return true;
            }
        }

        return false;
    }
}
