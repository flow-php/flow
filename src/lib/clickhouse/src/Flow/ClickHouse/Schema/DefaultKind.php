<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

enum DefaultKind: string
{
    case ALIAS = 'ALIAS';
    case DEFAULT = 'DEFAULT';
    case EPHEMERAL = 'EPHEMERAL';
    case MATERIALIZED = 'MATERIALIZED';
}
