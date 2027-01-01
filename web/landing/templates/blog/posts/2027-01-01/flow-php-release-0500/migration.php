<?php

declare(strict_types=1);

namespace App\Migrations;

use Flow\ClickHouse\Migrations\Migration;
use Flow\ClickHouse\Migrations\MigrationContext;

return new class implements Migration {
    public function migrate(MigrationContext $context): void
    {
        $context->client->execute(<<<'SQL'
            CREATE TABLE `analytics`.`orders` (`id` UInt64, `customer_id` UInt64, `status` LowCardinality(String), `created_at` DateTime) ENGINE = MergeTree ORDER BY (id)
            SQL);
    }
};
