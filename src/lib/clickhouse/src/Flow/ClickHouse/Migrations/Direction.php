<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

enum Direction: string
{
    case DOWN = 'down';
    case UP = 'up';
}
