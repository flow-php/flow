<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Mother;

use Flow\ETL\Values\Schema;

use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class NullableColumnsMother
{
    public static function bothNullable(): Schema
    {
        return schema(int_schema('a', nullable: true), int_schema('b', nullable: true));
    }

    public static function noneNullable(): Schema
    {
        return schema(int_schema('a'), int_schema('b'));
    }

    public static function onlyBNullable(): Schema
    {
        return schema(int_schema('a'), int_schema('b', nullable: true));
    }

    public static function groupedValues(): Schema
    {
        return schema(
            str_schema('g'),
            int_schema('v'),
            int_schema('n', nullable: true),
            str_schema('s'),
            str_schema('t', nullable: true),
        );
    }
}
