<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Infrastructure\PgSql;

use Flow\PostgreSql\Client\Types\ResultCaster;
use PgSql\Result;

use function array_filter;
use function is_string;
use function pg_field_name;
use function pg_field_type_oid;
use function pg_num_fields;

final readonly class ConvertingColumns
{
    /**
     * @var array<string, string>
     */
    private array $types;

    /**
     * @param array<string, string> $types column name => type name; types that ResultCaster does not convert are dropped
     */
    public function __construct(
        array $types,
        private ResultCaster $caster,
    ) {
        $this->types = array_filter($types, $caster->converts(...));
    }

    // by name, last wins, as pg_fetch_assoc() and pg_fetch_all() collapse duplicate output names
    public static function of(Result $result, ResultCaster $caster): self
    {
        $types = [];

        foreach (new ResultColumns()->of($result) as $column) {
            $types[$column['name']] = $column['type'];
        }

        return new self($types, $caster);
    }

    /**
     * @param array<int, string> $typeNames oid => type name
     */
    public static function byOid(Result $result, array $typeNames, ResultCaster $caster): self
    {
        $types = [];

        for ($i = 0, $count = pg_num_fields($result); $i < $count; $i++) {
            // pg_field_type() would send a pg_type lookup on this connection and end a stream
            $types[pg_field_name($result, $i)] = $typeNames[(int) pg_field_type_oid($result, $i)] ?? '';
        }

        // '' is not converted, so a later duplicate of an unknown type removes the name, as in of()
        return new self($types, $caster);
    }

    /**
     * @param array<array-key, mixed> $row
     *
     * @return array<string, mixed>
     */
    public function convert(array $row): array
    {
        foreach ($this->types as $column => $type) {
            // @mago-ignore analysis:mixed-assignment
            $value = $row[$column] ?? null;

            if (is_string($value)) {
                $row[$column] = $this->caster->cast($value, $type);
            }
        }

        /** @var array<string, mixed> $row */
        return $row;
    }
}
