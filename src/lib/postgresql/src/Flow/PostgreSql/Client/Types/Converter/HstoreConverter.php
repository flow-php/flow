<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Flow\PostgreSql\Client\Exception\ValueConversionException;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\Types\Type;

use function addcslashes;
use function array_keys;
use function array_map;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function implode;
use function is_array;
use function is_string;
use function strcspn;
use function strlen;
use function substr;

final class HstoreConverter implements ValueConverter
{
    /**
     * @return Type<array<int|string, null|string>>
     */
    public function flowType(): Type
    {
        return type_map(type_string(), type_optional(type_string()));
    }

    /**
     * @throws ValueConversionException when the text is not hstore output
     *
     * @return array<int|string, null|string>
     */
    public function fromDatabase(string $value): array
    {
        $map = [];
        $position = 0;
        $length = strlen($value);

        while ($position < $length) {
            $key = self::readQuoted($value, $position);

            if ($key === null || substr($value, $position, 2) !== '=>') {
                throw self::cannotRead($value);
            }

            $position += 2;

            if (substr($value, $position, 4) === 'NULL') {
                $map[$key] = null;
                $position += 4;
            } else {
                $map[$key] = self::readQuoted($value, $position) ?? throw self::cannotRead($value);
            }

            if ($position === $length) {
                break;
            }

            if (substr($value, $position, 2) !== ', ' || ($position + 2) === $length) {
                throw self::cannotRead($value);
            }

            $position += 2;
        }

        return $map;
    }

    public function supportedTypeNames(): array
    {
        return ['hstore'];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null || is_string($value)) {
            return $value;
        }

        if (!is_array($value)) {
            throw ValueConversionException::cannotConvert($value, 'hstore');
        }

        return implode(', ', array_map(self::encodePair(...), array_keys($value), $value));
    }

    public function keepsText(): bool
    {
        return false;
    }

    private static function cannotRead(string $value): ValueConversionException
    {
        return ValueConversionException::cannotRead($value, 'hstore', 'a value of the hstore extension');
    }

    private static function encodePair(int|string $key, mixed $item): string
    {
        return (
            self::quote((string) $key) . '=>' . match (true) {
                $item === null => 'NULL',
                is_string($item) => self::quote($item),
                default => throw ValueConversionException::cannotConvert($item, 'hstore value'),
            }
        );
    }

    private static function quote(string $text): string
    {
        return '"' . addcslashes($text, '"\\') . '"';
    }

    private static function readQuoted(string $text, int &$position): ?string
    {
        if (($text[$position] ?? '') !== '"') {
            return null;
        }

        $position++;
        $quoted = '';

        while (true) {
            $span = strcspn($text, '"\\', $position);
            $quoted .= substr($text, $position, $span);
            $position += $span + 1;

            if (($text[$position - 1] ?? '') === '"') {
                return $quoted;
            }

            if ($position >= strlen($text)) {
                return null;
            }

            $quoted .= $text[$position];
            $position++;
        }
    }
}
