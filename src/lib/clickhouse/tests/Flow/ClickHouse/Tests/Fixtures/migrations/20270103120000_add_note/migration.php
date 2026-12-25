<?php

declare(strict_types=1);

use Flow\ClickHouse\Migrations\Migration;
use Flow\ClickHouse\Migrations\MigrationContext;

return new class implements Migration {
    public function migrate(MigrationContext $context): void
    {
        $context->client->execute('ALTER TABLE orders ADD COLUMN note String');
    }
};
