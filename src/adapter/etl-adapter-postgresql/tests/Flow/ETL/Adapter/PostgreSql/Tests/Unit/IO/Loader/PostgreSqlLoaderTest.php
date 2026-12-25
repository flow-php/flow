<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Unit\IO\Loader;

use Flow\ETL\Adapter\PostgreSql\IO\Loader\LoaderOptions\DeleteOptions;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\LoaderOptions\UpdateOptions;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\Operation;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\PostgreSqlLoader;
use Flow\ETL\Adapter\PostgreSql\Tests\Double\SpyClient;
use Flow\ETL\Adapter\PostgreSql\Tests\Mother\WideRowsMother;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\PostgreSql\Client\Client;
use Flow\PostgreSql\Client\Types\ValueConverters;
use LogicException;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;

use function Flow\ETL\Adapter\PostgreSql\pgsql_delete_options;
use function Flow\ETL\Adapter\PostgreSql\pgsql_insert_options;
use function Flow\ETL\Adapter\PostgreSql\pgsql_update_options;
use function Flow\ETL\Adapter\PostgreSql\to_pgsql_table;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\rows;
use function Flow\ETL\DSL\schema;

final class PostgreSqlLoaderTest extends TestCase
{
    public function test_its_collection_is_the_table(): void
    {
        static::assertSame('contacts', new PostgreSqlLoader(new SpyClient(), 'contacts')->collection());
    }

    public function test_load_delete_requires_delete_options(): void
    {
        $client = $this->createMockClient();
        $client->expects(self::never())->method('execute');

        $loader = new PostgreSqlLoader($client, 'test_table');
        $loader->withOperation(Operation::DELETE);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('DeleteOptions must be set for DELETE operation');

        $loader->load(array_to_rows([['id' => 1]], schema(int_schema('id'))), flow_context()->backend());
    }

    public function test_load_delete_requires_primary_keys(): void
    {
        $client = $this->createMockClient();
        $client->expects(self::never())->method('execute');

        $loader = new PostgreSqlLoader($client, 'test_table');
        $loader->withOperation(Operation::DELETE);
        $loader->withDeleteOptions(new DeleteOptions([]));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Primary keys must be specified for DELETE operation');

        $loader->load(array_to_rows([['id' => 1]], schema(int_schema('id'))), flow_context()->backend());
    }

    public function test_load_update_requires_primary_keys(): void
    {
        $client = $this->createMockClient();
        $client->expects(self::never())->method('execute');

        $loader = new PostgreSqlLoader($client, 'test_table');
        $loader->withOperation(Operation::UPDATE);
        $loader->withUpdateOptions(new UpdateOptions([]));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Primary keys must be specified for UPDATE operation');

        $loader->load(array_to_rows([['id' => 1]], schema(int_schema('id'))), flow_context()->backend());
    }

    public function test_load_update_requires_update_options(): void
    {
        $client = $this->createMockClient();
        $client->expects(self::never())->method('execute');

        $loader = new PostgreSqlLoader($client, 'test_table');
        $loader->withOperation(Operation::UPDATE);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('UpdateOptions must be set for UPDATE operation');

        $loader->load(array_to_rows([['id' => 1]], schema(int_schema('id'))), flow_context()->backend());
    }

    public function test_a_chunked_insert_joins_a_callers_transaction(): void
    {
        $client = new SpyClient(transactionNestingLevel: 1);

        // 70 columns x 1000 rows: 936 rows fit under the cap, so the INSERT is two statements
        new PostgreSqlLoader($client, 'wide')->load(WideRowsMother::of(70, 1000), flow_context()->backend());

        static::assertSame(['execute', 'execute'], $client->calls);
    }

    public function test_a_failing_chunk_rolls_back_the_transaction_the_loader_opened(): void
    {
        $client = new SpyClient()->willFailExecute(2, new LogicException('second statement failed'));

        $thrown = null;

        try {
            new PostgreSqlLoader($client, 'wide')->load(WideRowsMother::of(70, 1000), flow_context()->backend());
        } catch (LogicException $e) {
            $thrown = $e;
        }

        static::assertInstanceOf(LogicException::class, $thrown);
        static::assertSame(['beginTransaction', 'execute', 'execute', 'rollBack'], $client->calls);
    }

    public function test_a_chunked_insert_commits_the_transaction_the_loader_opened(): void
    {
        $client = new SpyClient();

        new PostgreSqlLoader($client, 'wide')->load(WideRowsMother::of(70, 1000), flow_context()->backend());

        static::assertSame(['beginTransaction', 'execute', 'execute', 'commit'], $client->calls);
    }

    public function test_a_failing_chunk_leaves_the_callers_transaction_to_the_caller(): void
    {
        $client = new SpyClient(transactionNestingLevel: 1)->willFailExecute(
            2,
            new LogicException('second statement failed'),
        );

        $thrown = null;

        try {
            new PostgreSqlLoader($client, 'wide')->load(WideRowsMother::of(70, 1000), flow_context()->backend());
        } catch (LogicException $e) {
            $thrown = $e;
        }

        static::assertInstanceOf(LogicException::class, $thrown);
        static::assertSame(['execute', 'execute'], $client->calls);
    }

    public function test_an_insert_that_exactly_fits_is_one_statement_without_a_transaction(): void
    {
        $client = new SpyClient();

        // 70 columns x 936 rows = 65 520 parameters, the most one statement can carry
        new PostgreSqlLoader($client, 'wide')->load(WideRowsMother::of(70, 936), flow_context()->backend());

        static::assertSame(['execute'], $client->calls);
    }

    public function test_load_with_empty_rows_does_not_call_client(): void
    {
        $client = $this->createMockClient();
        $client->expects(self::never())->method('execute');

        $loader = new PostgreSqlLoader($client, 'test_table');
        $loader->load(rows(schema()), flow_context()->backend());
    }

    /**
     * @return Client&MockObject
     */
    private function createMockClient(): Client
    {
        $client = $this->createMock(Client::class);
        $client->method('converters')->willReturn(new ValueConverters());

        return $client;
    }

    public function test_update_options_without_the_update_operation_are_refused(): void
    {
        $client = new SpyClient();

        try {
            to_pgsql_table($client, 'orders')
                ->withUpdateOptions(pgsql_update_options(['id']))
                ->load(array_to_rows([['id' => 1]], schema(int_schema('id'))), flow_context()->backend());
            static::fail('load() must refuse the update options');
        } catch (RuntimeException $e) {
            static::assertSame(
                'UpdateOptions are set, but the operation INSERT does not read them. Call ->withOperation(Operation::UPDATE), or remove ->withUpdateOptions().',
                $e->getMessage(),
            );
        }

        static::assertSame(0, $client->callsTo('execute'));
    }

    public function test_delete_options_without_the_delete_operation_are_refused(): void
    {
        $client = new SpyClient();

        try {
            to_pgsql_table($client, 'orders')
                ->withDeleteOptions(pgsql_delete_options(['id']))
                ->load(array_to_rows([['id' => 1]], schema(int_schema('id'))), flow_context()->backend());
            static::fail('load() must refuse the delete options');
        } catch (RuntimeException $e) {
            static::assertSame(
                'DeleteOptions are set, but the operation INSERT does not read them. Call ->withOperation(Operation::DELETE), or remove ->withDeleteOptions().',
                $e->getMessage(),
            );
        }

        static::assertSame(0, $client->callsTo('execute'));
    }

    public function test_insert_options_with_another_operation_are_refused(): void
    {
        $client = new SpyClient();

        try {
            to_pgsql_table($client, 'orders')
                ->withOperation(Operation::UPDATE)
                ->withUpdateOptions(pgsql_update_options(['id']))
                ->withInsertOptions(pgsql_insert_options())
                ->load(array_to_rows([['id' => 1]], schema(int_schema('id'))), flow_context()->backend());
            static::fail('load() must refuse the insert options');
        } catch (RuntimeException $e) {
            static::assertSame(
                'InsertOptions are set, but the operation UPDATE does not read them. Call ->withOperation(Operation::INSERT), or remove ->withInsertOptions().',
                $e->getMessage(),
            );
        }

        static::assertSame(0, $client->callsTo('execute'));
    }

    public function test_unread_options_are_refused_also_for_empty_rows(): void
    {
        $client = new SpyClient();

        try {
            to_pgsql_table($client, 'orders')
                ->withUpdateOptions(pgsql_update_options(['id']))
                ->load(rows(schema()), flow_context()->backend());
            static::fail('load() must refuse the update options');
        } catch (RuntimeException $e) {
            static::assertSame(
                'UpdateOptions are set, but the operation INSERT does not read them. Call ->withOperation(Operation::UPDATE), or remove ->withUpdateOptions().',
                $e->getMessage(),
            );
        }

        static::assertSame(0, $client->callsTo('execute'));
    }
}
