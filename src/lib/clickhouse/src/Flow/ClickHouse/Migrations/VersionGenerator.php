<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

interface VersionGenerator
{
    public function generate(): Version;
}
