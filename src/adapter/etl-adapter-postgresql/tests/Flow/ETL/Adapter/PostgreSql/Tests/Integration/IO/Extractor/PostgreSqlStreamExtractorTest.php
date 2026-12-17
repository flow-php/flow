<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Integration\IO\Extractor;

use Flow\ETL\Adapter\PostgreSql\Tests\IntegrationTestCase;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Signal;
use Flow\PostgreSql\Client\Exception\ConnectionException;
use PHPUnit\Framework\Attributes\RequiresFunction;

use function array_column;
use function Flow\ETL\Adapter\PostgreSql\from_pgsql_stream;
use function Flow\ETL\Adapter\PostgreSql\to_pgsql_table;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\flow_context;
use function Flow\PostgreSql\DSL\agg_count;
use function Flow\PostgreSql\DSL\asc;
use function Flow\PostgreSql\DSL\col;
use function Flow\PostgreSql\DSL\column;
use function Flow\PostgreSql\DSL\column_type_integer;
use function Flow\PostgreSql\DSL\column_type_text;
use function Flow\PostgreSql\DSL\create;
use function Flow\PostgreSql\DSL\insert;
use function Flow\PostgreSql\DSL\literal;
use function Flow\PostgreSql\DSL\select;
use function Flow\PostgreSql\DSL\table;
use function range;
use function sprintf;

#[RequiresFunction('pg_set_chunked_rows_size')]
final class PostgreSqlStreamExtractorTest extends IntegrationTestCase
{
    private string $tableName = 'flow_postgresql_stream_test';

    private string $targetName = 'flow_postgresql_stream_target_test';

    protected function setUp(): void
    {
        parent::setUp();

        foreach ([$this->tableName, $this->targetName] as $name) {
            $this->client->execute(
                create()
                    ->table($name)
                    ->column(column('id', column_type_integer())->primaryKey())
                    ->column(column('name', column_type_text())),
            );
        }

        $insert = insert()->into($this->tableName)->columns('id', 'name');

        for ($i = 1; $i <= 25; $i++) {
            $insert = $insert->values(literal($i), literal(sprintf('User_%02d', $i)));
        }

        $this->client->execute($insert);
    }

    public function test_extracts_all_rows_with_stream(): void
    {
        $rows = df()
            ->read(from_pgsql_stream(
                $this->client,
                select(col('id'), col('name'))->from(table($this->tableName))->orderBy(asc(col('id'))),
            )->withBatchSize(5))
            ->fetch()
            ->toArray();

        static::assertSame(range(1, 25), array_column($rows, 'id'));
        static::assertSame('User_25', $rows[24]['name']);
    }

    public function test_same_client_loader_throws_stream_open(): void
    {
        try {
            df()
                ->read(from_pgsql_stream(
                    $this->client,
                    select(col('id'), col('name'))->from(table($this->tableName))->orderBy(asc(col('id'))),
                )->withBatchSize(5))
                ->write(to_pgsql_table($this->client, $this->targetName))
                ->run();

            static::fail('a loader on the streaming client must be refused');
        } catch (ConnectionException $e) {
            static::assertStringStartsWith('Another query is still streaming rows on this client:', $e->getMessage());
        }

        static::assertSame(0, $this->client->fetchScalarInt(select(agg_count())->from(table($this->targetName))));
    }

    public function test_stop_and_maximum_inside_transaction_then_commit(): void
    {
        $this->client->beginTransaction();

        $extraction = from_pgsql_stream(
            $this->client,
            select(col('id'))->from(table($this->tableName))->orderBy(asc(col('id'))),
        )
            ->withBatchSize(2)
            ->withMaximum(3)
            ->extract(flow_context()->backend(), new Criteria());

        static::assertSame(2, $extraction->current()->count());

        $extraction->send(Signal::STOP);
        unset($extraction);

        $this->client->execute(
            insert()->into($this->targetName)->columns('id', 'name')->values(literal(1), literal('after the stream')),
        );
        $this->client->commit();

        static::assertSame(1, $this->client->fetchScalarInt(select(agg_count())->from(table($this->targetName))));
    }
}
