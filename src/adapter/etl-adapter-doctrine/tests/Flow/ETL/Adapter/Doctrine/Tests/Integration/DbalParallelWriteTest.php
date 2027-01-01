<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Doctrine\Tests\Integration;

use Doctrine\DBAL\Schema\Column;
use Doctrine\DBAL\Schema\Table;
use Doctrine\DBAL\Types\Types;
use Flow\ETL\Adapter\Doctrine\IO\Loader\DbalLoader;
use Flow\ETL\Adapter\Doctrine\Tests\IntegrationTestCase;
use Flow\ETL\Runtime\Launcher\CutReason;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\ReaderRoundTrip;
use Flow\ETL\Tests\Mother\LaunchCutMother;

use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\process_launcher;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Floe\DSL\from_floe;

final class DbalParallelWriteTest extends IntegrationTestCase
{
    public function test_a_dbal_loader_ships(): void
    {
        $extractor = from_floe(path('memory://dbal-ships/*.floe'), filesystem: memory_filesystem());
        $loader = new DbalLoader('flow_parallel_write', $this->sqliteConnectionParams());
        $prefix = LaunchCutMother::countingOnly($extractor, $loader);

        static::assertSame([$loader], $prefix->steps->steps);
        static::assertSame(CutReason::end, $prefix->end);
    }

    public function test_dbal_loader_writes_from_workers(): void
    {
        // no key, as the fixture files share ids; PostgreSQL, as SQLite refuses two workers inserting at once
        $this->pgsqlDatabaseContext->createTable(new Table($table = 'flow_parallel_write', [
            Column::editor()->setUnquotedName('id')->setTypeName(Types::INTEGER)->setNotNull(true)->create(),
        ]));
        $scratch = ReaderRoundTrip::scratch('dbal-parallel-write');

        foreach (['a', 'b', 'c'] as $name) {
            FloeFilesContext::writeSections(native_local_filesystem(), $scratch->uri() . "/{$name}.floe", 2, 10);
        }

        $launcher = process_launcher(capacity(slots: 2, split_bytes: 200, threshold_bytes: 1), exchange_root: $scratch);

        data_frame(config_builder()->launcher($launcher)->build())
            ->read(from_floe($scratch->suffix('/*.floe')))
            ->write(new DbalLoader($table, $this->postgresqlConnectionParams()))
            ->run();

        static::assertSame(60, $this->pgsqlDatabaseContext->tableCount($table));

        native_local_filesystem()->rm($scratch);
    }

    public function test_dbal_loader_writes_from_a_worker_to_sqlite_through_pdo(): void
    {
        // one worker: SQLite refuses two writers at once (database is locked)
        $this->sqliteDatabaseContext->createTable(new Table($table = 'flow_parallel_write', [
            Column::editor()->setUnquotedName('id')->setTypeName(Types::INTEGER)->setNotNull(true)->create(),
        ]));
        $scratch = ReaderRoundTrip::scratch('dbal-parallel-write-sqlite');

        foreach (['a', 'b', 'c'] as $name) {
            FloeFilesContext::writeSections(native_local_filesystem(), $scratch->uri() . "/{$name}.floe", 2, 10);
        }

        data_frame(
            config_builder()
                ->launcher(process_launcher(
                    capacity(slots: 1, split_bytes: 200, threshold_bytes: 1),
                    exchange_root: $scratch,
                ))
                ->build(),
        )
            ->read(from_floe($scratch->suffix('/*.floe')))
            ->write(new DbalLoader($table, ['driver' => 'pdo_sqlite'] + $this->sqliteConnectionParams()))
            ->run();

        static::assertSame(60, $this->sqliteDatabaseContext->tableCount($table));

        native_local_filesystem()->rm($scratch);
    }
}
