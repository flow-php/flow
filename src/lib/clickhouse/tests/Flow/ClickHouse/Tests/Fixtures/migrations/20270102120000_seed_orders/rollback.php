<?php

declare(strict_types=1);

use Flow\ClickHouse\Migrations\MigrationContext;
use Flow\ClickHouse\Migrations\Rollback;

return new class implements Rollback {
    public function rollback(MigrationContext $context): void
    {
        $context->client->execute('TRUNCATE TABLE orders');
    }
};
