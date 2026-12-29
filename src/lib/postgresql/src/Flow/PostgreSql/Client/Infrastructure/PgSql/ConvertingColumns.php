<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Infrastructure\PgSql;

use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use PgSql\Result;

use function is_string;
use function pg_field_name;
use function pg_field_type_oid;
use function pg_num_fields;

final readonly class ConvertingColumns
{
    /**
     * @var array<string, ValueConverter>
     */
    private array $converters;

    /**
     * @param array<string, string> $types column name => type name
     */
    public function __construct(array $types, ValueConverters $valueConverters)
    {
        $converters = [];

        foreach ($types as $column => $type) {
            $converter = $valueConverters->forTypeName($type);

            if (!$converter->keepsText()) {
                $converters[$column] = $converter;
            }
        }

        $this->converters = $converters;
    }

    // by name, last wins, as pg_fetch_assoc() and pg_fetch_all() collapse duplicate output names
    public static function of(Result $result, ValueConverters $valueConverters): self
    {
        $types = [];

        foreach (new ResultColumns()->of($result) as $column) {
            $types[$column['name']] = $column['type'];
        }

        return new self($types, $valueConverters);
    }

    /**
     * @param array<int, string> $typeNames oid => type name
     */
    public static function byOid(Result $result, array $typeNames, ValueConverters $valueConverters): self
    {
        $types = [];

        for ($i = 0, $count = pg_num_fields($result); $i < $count; $i++) {
            // pg_field_type() would send a pg_type lookup on this connection and end a stream
            $types[pg_field_name($result, $i)] = $typeNames[(int) pg_field_type_oid($result, $i)] ?? '';
        }

        return new self($types, $valueConverters);
    }

    /**
     * @param array<array-key, mixed> $row
     *
     * @return array<string, mixed>
     */
    public function convert(array $row): array
    {
        foreach ($this->converters as $column => $converter) {
            // @mago-ignore analysis:mixed-assignment
            $value = $row[$column] ?? null;

            if (is_string($value)) {
                $row[$column] = $converter->fromDatabase($value);
            }
        }

        /** @var array<string, mixed> $row */
        return $row;
    }
}
