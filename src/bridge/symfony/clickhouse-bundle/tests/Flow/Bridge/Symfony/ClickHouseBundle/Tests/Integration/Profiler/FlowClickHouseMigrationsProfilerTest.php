<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Profiler;

use DateTimeImmutable;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\FlowClickHouseDataCollector;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\FlowClickHouseMigrationsDataCollector;
use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\FilesystemContext;
use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\SymfonyContext;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use PHPUnit\Framework\TestCase;
use Symfony\Component\HttpKernel\Profiler\Profiler;

use function array_column;
use function bin2hex;
use function Flow\Types\DSL\type_instance_of;
use function random_bytes;
use function restore_exception_handler;
use function substr_count;

final class FlowClickHouseMigrationsProfilerTest extends TestCase
{
    protected SymfonyContext $context;

    protected FilesystemContext $migrations;

    protected Client $server;

    protected string $table;

    protected function setUp(): void
    {
        $this->context = new SymfonyContext();
        $this->server = $this->context->server();
        $this->table = 'flow_profiler_' . bin2hex(random_bytes(4));
        $this->server->execute("CREATE TABLE {$this->table} (id UInt64) ENGINE = Memory");
        $this->migrations = new FilesystemContext();
        $this->migrations->writeTableMigration('20270101000001', 'first');
        $this->migrations->writeTableMigration('20270101000002', 'second');
        $this->migrations->writeTableMigration('20270101000003', 'third');
    }

    protected function tearDown(): void
    {
        $this->migrations->cleanup();
        $this->context->shutdown();
        $this->server->execute("DROP TABLE IF EXISTS {$this->table}");
        $this->server->execute("DROP TABLE IF EXISTS {$this->table}_migrations");
        restore_exception_handler();
    }

    public function test_panel_shows_an_executed_a_failed_and_a_pending_migration(): void
    {
        $this->context->bootWithProfiler($this->table, [
            'catalog_providers' => [['catalog' => ['databases' => [['name' => 'flow']]]]],
            'migrations' => [
                'enabled' => true,
                'directory' => $this->migrations->path()->path(),
                'table_name' => $this->table . '_migrations',
            ],
        ]);
        $this->context->recordMigration(
            ExecutedMigration::executed(Version::fromString('20270101000001'), new DateTimeImmutable(), 12, 1),
            ExecutedMigration::failed(
                Direction::UP,
                Version::fromString('20270101000002'),
                new DateTimeImmutable(),
                5,
                0,
                'Unknown type Nope',
            ),
        );

        $token = (string) $this->context->handle('/query')->headers->get('X-Debug-Token');
        $collector = type_instance_of(FlowClickHouseMigrationsDataCollector::class)->assert(
            $this->context
                ->service('test.profiler', Profiler::class)
                ->loadProfile($token)
                ?->getCollector('flow_clickhouse_migrations'),
        );
        $panel = $this->context->handle('/_profiler/' . $token . '?panel=flow_clickhouse_migrations');
        $html = (string) $panel->getContent();

        static::assertSame(['executed', 'failed', 'pending'], array_column($collector->getMigrations(), 'state'));
        static::assertSame(1, $collector->getFailedCount());
        static::assertSame(200, $panel->getStatusCode());
        static::assertStringContainsString('Flow ClickHouse Migrations', $html);
        static::assertStringContainsString('<strong>ClickHouse Migrations</strong>', $html);
        static::assertStringContainsString('Unknown type Nope', $html);
        static::assertStringContainsString('flow:clickhouse:migrations:resolve 20270101000002', $html);
        static::assertStringContainsString($this->table . '_migrations', $html);
        static::assertStringContainsString(
            'sf-toolbar-block-flow_clickhouse_migrations sf-toolbar-status-red',
            (string) $this->context->handle('/_wdt/' . $token)->getContent(),
        );
    }

    public function test_panel_names_a_failed_rollback_and_its_two_commands(): void
    {
        $this->context->bootWithProfiler($this->table, [
            'catalog_providers' => [['catalog' => ['databases' => [['name' => 'flow']]]]],
            'migrations' => [
                'enabled' => true,
                'directory' => $this->migrations->path()->path(),
                'table_name' => $this->table . '_migrations',
            ],
        ]);
        $this->context->recordMigration(
            ExecutedMigration::failed(
                Direction::UP,
                Version::fromString('20270101000001'),
                new DateTimeImmutable(),
                5,
                0,
                'Unknown type Nope',
            ),
            ExecutedMigration::failed(
                Direction::DOWN,
                Version::fromString('20270101000002'),
                new DateTimeImmutable(),
                5,
                1,
                'Unknown table gone',
            ),
            ExecutedMigration::started(Direction::DOWN, Version::fromString('20270101000003'), new DateTimeImmutable()),
        );

        $token = (string) $this->context->handle('/query')->headers->get('X-Debug-Token');
        $html = (string) $this->context
            ->handle('/_profiler/' . $token . '?panel=flow_clickhouse_migrations')
            ->getContent();

        static::assertSame(2, substr_count($html, '<span class="label status-error">Rollback failed</span>'));
        static::assertSame(1, substr_count($html, '<span class="label status-error">Failed</span>'));
        static::assertStringContainsString(
            '<div class="text-small">The rollback failed: Unknown table gone</div>',
            $html,
        );
        static::assertStringContainsString('<div class="text-small">Unknown type Nope</div>', $html);
        static::assertStringContainsString('The rollback started and has no end.', $html);
        static::assertStringContainsString(
            'flow:clickhouse:migrations:resolve 20270101000002 --executed</code> (run the rollback again)',
            $html,
        );
        static::assertStringContainsString(
            'flow:clickhouse:migrations:resolve 20270101000002 --pending</code> (the migration is rolled back)',
            $html,
        );
        static::assertSame(1, substr_count($html, '(go on)'));
    }

    public function test_migrations_panel_adds_no_entry_to_the_queries_panel(): void
    {
        $this->context->bootWithProfiler($this->table, [
            'catalog_providers' => [['catalog' => ['databases' => [['name' => 'flow']]]]],
            'migrations' => [
                'enabled' => true,
                'directory' => $this->migrations->path()->path(),
                'table_name' => $this->table . '_migrations',
            ],
        ]);

        $profile = $this->context
            ->service('test.profiler', Profiler::class)
            ->loadProfile((string) $this->context->handle('/one-query')->headers->get('X-Debug-Token'));

        static::assertSame(
            ['SELECT 1 AS one'],
            array_column(
                type_instance_of(FlowClickHouseDataCollector::class)
                    ->assert($profile?->getCollector('flow_clickhouse'))
                    ->getQueries()['default'] ?? [],
                'statement',
            ),
        );
        static::assertSame(
            3,
            type_instance_of(FlowClickHouseMigrationsDataCollector::class)
                ->assert($profile->getCollector('flow_clickhouse_migrations'))
                ->getPendingCount(),
        );
    }

    public function test_panel_renders_the_message_when_the_server_does_not_answer(): void
    {
        $this->context->bootWithProfiler($this->table, [
            'connections' => [
                'default' => ['dsn' => '%env(CLICKHOUSE_URL)%'],
                'unreachable' => ['dsn' => 'http://127.0.0.1:1/flow'],
            ],
            'catalog_providers' => [['catalog' => ['databases' => [['name' => 'flow']]]]],
            'migrations' => [
                'enabled' => true,
                'connection' => 'unreachable',
                'directory' => $this->migrations->path()->path(),
            ],
        ]);

        $token = (string) $this->context->handle('/query')->headers->get('X-Debug-Token');
        $panel = $this->context->handle('/_profiler/' . $token . '?panel=flow_clickhouse_migrations');

        static::assertSame(200, $panel->getStatusCode());
        static::assertStringContainsString('The migration state cannot be read:', (string) $panel->getContent());
        static::assertStringContainsString('Connection: unreachable', (string) $panel->getContent());
        static::assertStringContainsString(
            'sf-toolbar-block-flow_clickhouse_migrations sf-toolbar-status-red',
            (string) $this->context->handle('/_wdt/' . $token)->getContent(),
        );
    }

    public function test_collector_is_not_registered_when_the_toggle_is_off(): void
    {
        $this->context->bootWithProfiler($this->table, [
            'catalog_providers' => [['catalog' => ['databases' => [['name' => 'flow']]]]],
            'migrations' => ['enabled' => true, 'directory' => $this->migrations->path()->path()],
            'profiler' => ['enabled' => true, 'migrations' => false],
        ]);

        static::assertFalse($this->context->container()->has('flow.clickhouse.profiler.migrations_collector'));
        static::assertTrue($this->context->container()->has('flow.clickhouse.profiler.collector'));
    }

    public function test_collector_is_not_registered_without_migrations(): void
    {
        $this->context->bootWithProfiler($this->table);

        static::assertFalse($this->context->container()->has('flow.clickhouse.profiler.migrations_collector'));
    }
}
