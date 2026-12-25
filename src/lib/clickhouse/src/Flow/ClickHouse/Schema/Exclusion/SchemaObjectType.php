<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Exclusion;

enum SchemaObjectType: string
{
    case FUNCTION = 'function';
    case MATERIALIZED_VIEW = 'materialized_view';
    case TABLE = 'table';
    case VIEW = 'view';
}
