<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client\RowMapper;

use Flow\ClickHouse\Client\RowMapper;
use Flow\ClickHouse\Exception\MappingException;
use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\Types\Type;
use Flow\Types\Type\Logical\StructureType;
use Throwable;

use function array_column;

/**
 * @template TType
 * @template TOut
 *
 * @implements RowMapper<TOut>
 */
final readonly class TypeMapper implements RowMapper
{
    /**
     * @param null|Type<TType> $type null: the row type of the context
     * @param null|RowMapper<TOut> $next
     */
    public function __construct(
        private ?Type $type = null,
        private ?RowMapper $next = null,
    ) {}

    public function map(array $row, Context $context): mixed
    {
        $type = $this->type ?? $context->rowType();

        try {
            $result = $type->cast($row);
        } catch (Throwable $e) {
            throw (
                $type instanceof StructureType
                    ? TypeMappingException::forIntegerMapKey(array_column($type->elements(), 'type', 'name'), $row)
                    : null
            ) ?? new MappingException('Failed to map database row to type: ' . $e->getMessage(), previous: $e);
        }

        if ($this->next === null) {
            /** @var TOut $result */
            return $result;
        }

        /** @var array<string, mixed> $result */
        return $this->next->map($result, $context);
    }
}
