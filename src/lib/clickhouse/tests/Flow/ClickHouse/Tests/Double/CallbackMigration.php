<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Double;

use Closure;
use Flow\ClickHouse\Migrations\Migration;
use Flow\ClickHouse\Migrations\MigrationContext;
use Flow\ClickHouse\Migrations\Rollback;

final readonly class CallbackMigration implements Migration, Rollback
{
    /**
     * @param Closure(MigrationContext): void $callback
     */
    public function __construct(
        private Closure $callback,
    ) {}

    public function migrate(MigrationContext $context): void
    {
        ($this->callback)($context);
    }

    public function rollback(MigrationContext $context): void
    {
        ($this->callback)($context);
    }
}
