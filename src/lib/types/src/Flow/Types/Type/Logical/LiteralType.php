<?php

declare(strict_types=1);

namespace Flow\Types\Type\Logical;

use Flow\Types\Exception\CastingException;
use Flow\Types\Exception\InvalidTypeException;
use Flow\Types\Type;

use function Flow\Types\DSL\type_literal;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function is_bool;
use function is_numeric;
use function is_string;
use function str_contains;

/**
 * @template T of bool|float|int|string
 *
 * @implements Type<T>
 */
final readonly class LiteralType implements Type
{
    /**
     * @param T $value
     */
    public function __construct(
        private bool|float|int|string $value,
    ) {}

    /**
     * @param array<array-key, mixed> $data
     *
     * @return LiteralType<bool|float|int|string>
     */
    public static function fromArray(array $data): self
    {
        $data = type_structure([
            'type' => type_literal('literal'),
            'value' => type_string(),
        ])->assert($data);

        return self::createFromString($data['value']);
    }

    /**
     * @return T
     */
    public function assert(mixed $value): bool|float|int|string
    {
        if ($this->isValid($value)) {
            return $value;
        }

        throw InvalidTypeException::value($value, $this);
    }

    /**
     * @return T
     */
    public function cast(mixed $value): bool|float|int|string
    {
        if ($this->isValid($value)) {
            return $value;
        }

        throw new CastingException($value, $this);
    }

    public function isValid(mixed $value): bool
    {
        return $value === $this->value;
    }

    public function normalize(): array
    {
        return [
            'type' => 'literal',
            'value' => (string) $this->value,
        ];
    }

    public function toString(): string
    {
        if (is_string($this->value)) {
            return "'{$this->value}'";
        }

        if (is_bool($this->value)) {
            return $this->value ? 'true' : 'false';
        }

        return (string) $this->value;
    }

    /**
     * @return LiteralType<bool|float|int|string>
     */
    private static function createFromString(string $value): self
    {
        return new self(self::parseScalar($value));
    }

    private static function parseScalar(string $value): bool|float|int|string
    {
        return match (true) {
            $value === 'true' => true,
            $value === 'false' => false,
            is_numeric($value) && str_contains($value, '.') => (float) $value,
            is_numeric($value) => (int) $value,
            default => $value,
        };
    }
}
