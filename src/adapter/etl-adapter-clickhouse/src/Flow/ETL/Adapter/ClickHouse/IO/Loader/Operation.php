<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Loader;

enum Operation: string
{
    case DELETE = 'delete';
    case INSERT = 'insert';
    case LIGHTWEIGHT_UPDATE = 'lightweight_update';
    case UPDATE = 'update';
}
