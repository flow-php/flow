<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\Lock;

use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Migrations\Lock\TableMigrationLock;
use Flow\ClickHouse\Tests\Context\TableLockContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_slice;
use function gethostname;
use function getmypid;
use function preg_quote;
use function sprintf;

final class TableMigrationLockTest extends TestCase
{
    private const string FOREIGN = 'web-1, process 4711, since 2027-01-04 12:00:00 UTC (token 0123456789abcdef)';

    public function test_acquire_on_one_host(): void
    {
        $context = new TableLockContext();
        $context->willFindHosts(1);
        $context->transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));

        static::assertTrue($context->lock->acquire('shop.flow_migrations'));
        static::assertSame(['stream', 'execute'], $context->transport->calls);
        static::assertSame(
            'SELECT max(hosts) AS hosts FROM (SELECT uniqExact(host_name, port) AS hosts FROM system.clusters GROUP BY cluster HAVING max(is_local) = 1)',
            $context->statements()[0],
        );
        static::assertMatchesRegularExpression(
            sprintf(
                "/^CREATE TABLE `shop`\\.`flow_migrations_lock` \\(`id` UInt8\\) ENGINE = Memory COMMENT '%s, process %d, since \\d{4}-\\d\\d-\\d\\d \\d\\d:\\d\\d:\\d\\d UTC \\(token [0-9a-f]{16}\\)'$/D",
                preg_quote((string) gethostname(), '/'),
                getmypid(),
            ),
            $context->statements()[1],
        );
    }

    public function test_a_name_without_a_database_uses_the_database_of_the_connection(): void
    {
        $context = new TableLockContext();
        $context->willFindHosts(3);
        $context->willFindEngine('Replicated');
        $context->transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));
        $context->willFindComment(self::FOREIGN);

        static::assertTrue($context->lock->acquire('flow_migrations'));
        static::assertSame(
            'web-1, process 4711, since 2027-01-04 12:00:00 UTC. If it does not run any more: DROP TABLE `default`.`flow_migrations_lock`.',
            $context->lock->holder('flow_migrations'),
        );
        static::assertSame(['database' => 'default'], $context->transport->queries[1]['parameters']);
        static::assertStringStartsWith('CREATE TABLE `default`.`flow_migrations_lock` ', $context->statements()[2]);
        static::assertSame(
            ['database' => 'default', 'table' => 'flow_migrations_lock'],
            $context->transport->queries[3]['parameters'],
        );
    }

    public function test_acquire_in_a_database_that_does_not_exist(): void
    {
        $context = new TableLockContext();
        $context->willFindHosts(3);
        $context->transport->willStream([], []);

        $this->expectExceptionObject($context->willRefuse(81));

        $context->lock->acquire('shop.flow_migrations');
    }

    public function test_acquire_of_a_held_lock(): void
    {
        $context = new TableLockContext();
        $context->willFindHosts(1);
        $context->willRefuse(57);

        static::assertFalse($context->lock->acquire('shop.flow_migrations'));
        static::assertSame(['stream', 'execute'], $context->transport->calls);
    }

    public function test_acquire_on_a_cluster_with_a_replicated_database(): void
    {
        $context = new TableLockContext();
        $context->willFindHosts(3);
        $context->willFindEngine('Replicated');
        $context->transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));

        static::assertTrue($context->lock->acquire('shop.flow_migrations'));
        static::assertSame(['stream', 'stream', 'execute'], $context->transport->calls);
        static::assertSame(['database' => 'shop'], $context->transport->queries[1]['parameters']);
    }

    public function test_acquire_on_a_cluster_with_another_database(): void
    {
        $context = new TableLockContext();
        $context->willFindHosts(3);
        $context->willFindEngine('Atomic');

        try {
            $context->lock->acquire('shop.flow_migrations');
            static::fail('The cluster was not refused.');
        } catch (MigrationException $e) {
            static::assertSame(
                'This server belongs to a cluster of 3 hosts, and database "shop" has engine Atomic. A lock table there does not stop a run on another server. Use a database with engine Replicated, or pass an own MigrationLock, or NoMigrationLock if only one process runs migrations.',
                $e->getMessage(),
            );
        }

        static::assertSame(['stream', 'stream'], $context->transport->calls);
    }

    #[TestWith([0, true])]
    #[TestWith([0, false])]
    #[TestWith([159, true])]
    #[TestWith([159, false])]
    public function test_acquire_reads_the_owner_if_the_answer_is_not_clear(int $code, bool $own): void
    {
        $context = new TableLockContext();
        $comment = $context->acquired();
        $context->willFindHosts(1);
        $context->willRefuse($code);
        $context->willFindComment($own ? $comment : self::FOREIGN);

        static::assertSame($own, $context->lock->acquire('shop.flow_migrations'));
        static::assertSame(
            [
                'sql' => 'SELECT comment FROM system.tables WHERE database = {database:String} AND name = {table:String}',
                'parameters' => ['database' => 'shop', 'table' => 'flow_migrations_lock'],
            ],
            $context->transport->queries[4],
        );
    }

    public function test_acquire_that_did_not_reach_the_server(): void
    {
        $context = new TableLockContext();
        $context->willFindHosts(1);
        $error = QueryException::cannotConnect('http://localhost:8123', 7, 'CREATE TABLE');
        $context->transport->willRefuse($error);
        $context->willFindComment(null);

        $this->expectExceptionObject($error);

        $context->lock->acquire('shop.flow_migrations');
    }

    public function test_acquire_with_a_stopped_replica_and_no_table(): void
    {
        $context = new TableLockContext();
        $context->willFindHosts(1);
        $context->willRefuse(159);
        $context->willFindComment(null);

        static::assertFalse($context->lock->acquire('shop.flow_migrations'));
    }

    public function test_acquire_with_another_error(): void
    {
        $context = new TableLockContext();
        $context->willFindHosts(1);

        $this->expectExceptionObject($context->willRefuse(497));

        $context->lock->acquire('shop.flow_migrations');
    }

    #[TestWith([self::FOREIGN, 'web-1, process 4711, since 2027-01-04 12:00:00 UTC'])]
    #[TestWith(['written by hand', 'written by hand'])]
    #[TestWith(['', 'a table without a comment'])]
    public function test_holder(string $comment, string $holder): void
    {
        $context = new TableLockContext();
        $context->willFindComment($comment);

        static::assertSame(
            $holder . '. If it does not run any more: DROP TABLE `shop`.`flow_migrations_lock`.',
            $context->lock->holder('shop.flow_migrations'),
        );
    }

    public function test_holder_without_the_table(): void
    {
        $context = new TableLockContext();
        $context->willFindComment(null);

        static::assertNull($context->lock->holder('shop.flow_migrations'));
    }

    public function test_release(): void
    {
        $context = new TableLockContext();
        $context->willFindComment($context->acquired());
        $context->transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));
        $context->lock->release('shop.flow_migrations');

        static::assertSame(['DROP TABLE `shop`.`flow_migrations_lock`'], array_slice($context->statements(), 3));
    }

    public function test_release_that_fails_and_leaves_no_table(): void
    {
        $context = new TableLockContext();
        $context->willFindComment($context->acquired());
        $context->willRefuse(159);
        $context->willFindComment(null);
        $context->lock->release('shop.flow_migrations');

        static::assertSame(['stream', 'execute', 'stream', 'execute', 'stream'], $context->transport->calls);
    }

    public function test_release_that_fails_and_leaves_the_own_table(): void
    {
        $context = new TableLockContext();
        $comment = $context->acquired();
        $context->willFindComment($comment);
        $error = $context->willRefuse(497);
        $context->willFindComment($comment);

        try {
            $context->lock->release('shop.flow_migrations');
            static::fail('The lock that is still held was not reported.');
        } catch (MigrationException $e) {
            static::assertSame(
                'The migration lock "shop.flow_migrations" is still held, because ClickHouse did not remove its table `shop`.`flow_migrations_lock`. Remove it before the next run: DROP TABLE `shop`.`flow_migrations_lock`. The error: '
                    . $error->getMessage(),
                $e->getMessage(),
            );
            static::assertSame($error, $e->getPrevious());
        }
    }

    public function test_release_of_a_name_without_a_database_names_the_database_of_the_connection(): void
    {
        $context = new TableLockContext();
        $context->willFindComment(self::FOREIGN);

        $this->expectExceptionObject(MigrationException::lockNotHeld(
            'flow_migrations',
            '`default`.`flow_migrations_lock`',
        ));

        $context->lock->release('flow_migrations');
    }

    #[TestWith(['flow_migrations', 'flow_migrations_lock'])]
    #[TestWith(['shop.flow_migrations', 'shop.flow_migrations_lock'])]
    public function test_the_name_of_the_lock_table(string $versionTable, string $lockTable): void
    {
        static::assertSame($lockTable, TableMigrationLock::tableNameFor($versionTable));
    }

    public function test_release_that_fails_and_leaves_a_table_of_another_run(): void
    {
        $context = new TableLockContext();
        $context->willFindComment($context->acquired());
        $context->willRefuse(0);
        $context->willFindComment(self::FOREIGN);

        $this->expectExceptionObject(MigrationException::lockNotHeld(
            'shop.flow_migrations',
            '`shop`.`flow_migrations_lock`',
        ));

        $context->lock->release('shop.flow_migrations');
    }

    #[TestWith([self::FOREIGN])]
    #[TestWith([null])]
    public function test_release_of_a_lock_that_is_not_held(?string $comment): void
    {
        $context = new TableLockContext();
        $context->acquired();
        $context->willFindComment($comment);

        try {
            $context->lock->release('shop.flow_migrations');
            static::fail('The release was not refused.');
        } catch (MigrationException $e) {
            static::assertSame(
                'The migration lock "shop.flow_migrations" was not held at release: somebody removed its table `shop`.`flow_migrations_lock` during the run. Make sure that no other process ran migrations at the same time.',
                $e->getMessage(),
            );
        }

        static::assertCount(3, $context->statements());
    }
}
