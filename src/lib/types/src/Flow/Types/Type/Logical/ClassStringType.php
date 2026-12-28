<?php

declare(strict_types=1);

namespace Flow\Types\Type\Logical;

use Flow\Types\Exception\CastingException;
use Flow\Types\Exception\InvalidArgumentException;
use Flow\Types\Exception\InvalidTypeException;
use Flow\Types\Type;

use function class_exists;
use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_class_string;
use function Flow\Types\DSL\type_literal;
use function Flow\Types\DSL\type_structure;
use function interface_exists;
use function is_a;
use function is_object;
use function is_string;

/**
 * @template T of class-string
 *
 * @implements Type<T>
 */
final readonly class ClassStringType implements Type
{
    /**
     * @param null|T $class
     */
    public function __construct(
        public ?string $class = null,
    ) {
        if ($class !== null && (!class_exists($class) && !interface_exists($class))) {
            throw new InvalidArgumentException("Class {$class} not found");
        }
    }

    /**
     * @param array<array-key, mixed> $data
     *
     * @return Type<class-string>
     */
    public static function fromArray(array $data): Type
    {
        $data = type_structure([
            'type' => type_literal('class_string'),
            'class' => structure_element('class', type_class_string(), optional: true),
        ])->assert($data);

        return new self($data['class'] ?? null);
    }

    /**
     * @return T
     */
    public function assert(mixed $value): string
    {
        if ($this->isValid($value)) {
            return $value;
        }

        throw InvalidTypeException::value($value, $this);
    }

    /**
     * @return T
     */
    public function cast(mixed $value): string
    {
        if ($this->isValid($value)) {
            return $value;
        }

        if (is_string($value)) {
            if (class_exists($value) || interface_exists($value)) {
                if ($this->class === null || is_a($value, $this->class, true)) {
                    /** @var T $value */
                    return $value;
                }
            }
        }

        if (is_object($value)) {
            $className = $value::class;

            if ($this->class === null || is_a($className, $this->class, true)) {
                /** @var T $className */
                return $className;
            }
        }

        throw new CastingException($value, $this);
    }

    public function isValid(mixed $value): bool
    {
        if (!is_string($value)) {
            return false;
        }

        if (!class_exists($value) && !interface_exists($value)) {
            return false;
        }

        if ($this->class === null) {
            return true;
        }

        return is_a($value, $this->class, true);
    }

    public function normalize(): array
    {
        $result = ['type' => 'class_string'];

        if ($this->class !== null) {
            $result['class'] = $this->class;
        }

        return $result;
    }

    public function toString(): string
    {
        return $this->class === null ? 'class-string' : 'class-string<' . $this->class . '>';
    }
}
