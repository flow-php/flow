<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Exclusion;

use InvalidArgumentException;

use function preg_match;
use function preg_quote;
use function sprintf;

final readonly class NameExclusionPolicy implements ExclusionPolicy
{
    private function __construct(
        private string $pattern,
    ) {}

    public static function any(): self
    {
        return new self('//');
    }

    public static function endsWith(string $suffix): self
    {
        return new self('/' . preg_quote($suffix, '/') . '$/D');
    }

    public static function exact(string $name): self
    {
        return new self('/^' . preg_quote($name, '/') . '$/D');
    }

    /**
     * @param string $pattern a regular expression with delimiters, for example "/^cache_\d+$/"
     *
     * @throws InvalidArgumentException
     */
    public static function pattern(string $pattern): self
    {
        if (@preg_match($pattern, '') === false) {
            throw new InvalidArgumentException(sprintf(
                '"%s" is not a regular expression. Use a pattern with delimiters, for example "/^cache_/".',
                $pattern,
            ));
        }

        return new self($pattern);
    }

    public static function startsWith(string $prefix): self
    {
        return new self('/^' . preg_quote($prefix, '/') . '/');
    }

    public function exclude(SchemaObject $object): bool
    {
        return preg_match($this->pattern, $object->name) === 1;
    }
}
