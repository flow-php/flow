<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

enum MigrationState: string
{
    case EXECUTED = 'executed';
    case FAILED = 'failed';
    case PENDING = 'pending';
    case UNAVAILABLE = 'unavailable';
}
