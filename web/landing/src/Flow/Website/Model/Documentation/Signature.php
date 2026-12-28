<?php

declare(strict_types=1);

namespace Flow\Website\Model\Documentation;

use function array_map;
use function array_merge;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function implode;
use function preg_replace;
use function rtrim;
use function strlen;

final readonly class Signature
{
    private const int LINE_LIMIT = 60;

    /**
     * @param array<array-key, mixed> $callable
     */
    public function __construct(
        private array $callable,
    ) {}

    /**
     * @return array<string, string>
     */
    public function referencedTypes(): array
    {
        $types = [];
        $items = [
            ...type_list(type_map(type_string(), type_mixed()))->assert($this->callable['return_type']),
            ...array_merge(...array_map(static fn(array $parameter): array => type_list(type_map(
                type_string(),
                type_mixed(),
            ))
                ->assert(
                    $parameter['type'],
                ), type_list(type_map(type_string(), type_mixed()))->assert($this->callable['parameters']))),
        ];

        foreach ($items as $item) {
            $namespace = type_optional(type_string())->assert($item['namespace'] ?? null);

            if ($namespace !== null && $namespace !== '') {
                $types[type_string()->assert($item['name'])] = $namespace . '\\' . type_string()->assert($item['name']);
            }
        }

        return $types;
    }

    public function toString(string $prefix = ''): string
    {
        $parameters = array_map(
            $this->parameter(...),
            type_list(type_map(type_string(), type_mixed()))->assert($this->callable['parameters']),
        );
        $name = type_string()->assert($this->callable['name']);
        $returnTypes = type_list(type_map(type_string(), type_mixed()))->assert($this->callable['return_type']);
        $returnType = $returnTypes === [] ? '' : ' : ' . $this->type($returnTypes);
        $oneLine = $prefix . $name . '(' . implode(', ', $parameters) . ')' . $returnType;

        if (strlen($oneLine) <= self::LINE_LIMIT) {
            return $oneLine;
        }

        return (
            $prefix
            . $name
            . "(\n"
            . implode('', array_map(static fn(string $parameter): string => '    ' . $parameter . ",\n", $parameters))
            . ')'
            . $returnType
        );
    }

    /**
     * @param array<array-key, mixed> $parameter
     */
    private function parameter(array $parameter): string
    {
        return (
            $this->type(type_list(type_map(type_string(), type_mixed()))->assert($parameter['type']))
            . (type_boolean()->assert($parameter['is_variadic']) ? ' ...$' : ' $')
            . type_string()->assert($parameter['name'])
            . (
                type_boolean()->assert($parameter['has_default_value'])
                    ? ' = '
                    . preg_replace(
                        '#\\\\?(?:[A-Za-z_]\\w*\\\\)*([A-Za-z_]\\w*)(?=\\(|::)#',
                        '$1',
                        type_string()->assert($parameter['default_value']),
                    )
                    : ''
            )
        );
    }

    /**
     * @param array<array<array-key, mixed>> $type
     */
    private function type(array $type): string
    {
        $output = '';

        foreach ($type as $item) {
            $name = type_string()->assert($item['name']);

            if (type_boolean()->assert($item['is_nullable']) && $name !== 'null') {
                $output .= '?';
            }

            $output .= $name . '|';

            if (type_boolean()->assert($item['is_variadic'])) {
                $output .= '...';
            }
        }

        return rtrim($output, '|');
    }
}
