<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Loader;
use Flow\ETL\IO\Loader\Closure;
use Flow\ETL\Values\Rows;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class StagedWrites
{
    public static function rows(): Rows
    {
        return array_to_rows(
            [['id' => 1, 'name' => 'a'], ['id' => 2, 'name' => 'b']],
            schema(int_schema('id'), str_schema('name')),
        );
    }

    public static function write(Loader $loader, ?Rows $rows = null): void
    {
        $loader->load($rows ?? self::rows(), flow_context()->backend());

        if ($loader instanceof Closure) {
            $loader->closure(new VoidProgress());
        }
    }
}
