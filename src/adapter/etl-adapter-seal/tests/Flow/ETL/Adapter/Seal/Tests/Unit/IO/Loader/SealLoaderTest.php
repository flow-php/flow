<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Seal\Tests\Unit\IO\Loader;

use Flow\ETL\Adapter\Seal\Tests\SealTestCase;
use Flow\ETL\Foundation\Exception\RuntimeException;

use function Flow\ETL\Adapter\Seal\to_seal_delete;
use function Flow\ETL\Adapter\Seal\to_seal_schema;
use function Flow\ETL\Adapter\Seal\to_seal_upsert;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\rows;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\string_schema;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;

final class SealLoaderTest extends SealTestCase
{
    public function test_its_collection_is_the_index(): void
    {
        static::assertSame(
            'users',
            to_seal_upsert(
                $this->sealContext()->engine(to_seal_schema(schema(str_schema('id')), 'users', 'id')),
                'users',
            )->collection(),
        );
    }

    public function test_deleting_with_a_non_scalar_identifier_entry_throws(): void
    {
        $engine = $this->sealContext()->engine(to_seal_schema(schema(str_schema('id')), 'users', 'id'));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Column "id" cannot be used as a document identifier for DELETE operation',
        );

        to_seal_delete($engine, 'users')->load(array_to_rows([['id' => [
            '1',
            '2',
        ]]], schema(list_schema('id', type_list(type_string())))), flow_context()->backend());
    }

    public function test_deleting_empty_rows_removes_no_documents(): void
    {
        $engine = $this->sealContext()->engine(to_seal_schema(schema(str_schema('id')), 'users', 'id'));

        to_seal_upsert($engine, 'users')->load(array_to_rows([[
            'id' => '1',
        ]], schema(string_schema('id'))), flow_context()->backend());
        to_seal_delete($engine, 'users')->load(rows(schema()), flow_context()->backend());

        static::assertSame(1, $engine->countDocuments('users'));
    }

    public function test_loading_empty_rows_writes_no_documents(): void
    {
        $engine = $this->sealContext()->engine(to_seal_schema(schema(str_schema('id')), 'users', 'id'));

        to_seal_upsert($engine, 'users')->load(rows(schema()), flow_context()->backend());

        static::assertSame(0, $engine->countDocuments('users'));
    }

    public function test_with_bulk_size_returns_the_same_loader_instance(): void
    {
        $loader = to_seal_upsert(
            $this->sealContext()->engine(to_seal_schema(schema(str_schema('id')), 'users', 'id')),
            'users',
        );

        static::assertSame($loader, $loader->withBulkSize(50));
    }

    public function test_with_identifier_entry_returns_the_same_loader_instance(): void
    {
        $loader = to_seal_delete(
            $this->sealContext()->engine(to_seal_schema(schema(str_schema('id')), 'users', 'id')),
            'users',
        );

        static::assertSame($loader, $loader->withIdentifierColumn('sku'));
    }
}
