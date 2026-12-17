<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\XML\Tests\Integration\IO\Extractor;

use DateTimeImmutable;
use Flow\ETL\Adapter\XML\IO\Extractor\XMLParserExtractor;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Foundation\Exception\SchemaMismatchException;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Tests\Context\ExtractedRows;
use Flow\ETL\Tests\Context\MemoryFiles;
use Flow\ETL\Tests\Context\SplitCoverage;
use Flow\ETL\Tests\Double\CountingFilesystem;
use Flow\ETL\Tests\Double\RecordingFilesystem;
use Flow\ETL\Tests\Double\SpyBackend;
use Flow\ETL\Tests\Double\UnsizedFilesystem;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Cardinality;
use Flow\Filesystem\Tests\Double\RejectingFilter;

use function array_keys;
use function file_get_contents;
use function Flow\ETL\Adapter\XML\from_xml;
use function Flow\ETL\Adapter\XML\to_xml;
use function Flow\ETL\DSL\config;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\xml_schema;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Filesystem\DSL\path_real;
use function Flow\Types\DSL\type_string;
use function iterator_to_array;

final class XMLParserExtractorTest extends FlowIntegrationTestCase
{
    public function test_a_list_reads_its_files_in_list_order(): void
    {
        static::assertSame(
            [['id' => '2'], ['id' => '1']],
            df()
                ->read(from_xml(['memory://list/b.xml', 'memory://list/a.xml'], 'root/item', MemoryFiles::with([
                    'memory://list/a.xml' => '<root><item><id>1</id></item></root>',
                    'memory://list/b.xml' => '<root><item><id>2</id></item></root>',
                ])))
                ->withColumn('id', ref('node')->xpath('/item/id')->domElementValue())
                ->select('id')
                ->fetch()
                ->toArray(),
        );
    }

    public function test_extract_does_not_mutate_user_provided_schema(): void
    {
        $schema = schema(xml_schema('node'));

        $extractor = from_xml(__DIR__ . '/../../../Fixtures/cross_stream/*/file.xml', 'root/item')
            ->withSchema($schema)
            ->withMetadataColumns(true);

        df(config_builder())->read($extractor)->run();
        df(config_builder())->read($extractor)->run();

        static::assertNull($schema->findDefinition('date'));
        static::assertNull($schema->findDefinition('_input_file_uri'));
    }

    public function test_limit(): void
    {
        $extractor = from_xml(path_real(__DIR__ . '/../../../Fixtures/flow_orders.xml'))->withXMLNodePath('root/row');
        $extractor->withBatchSize(1);

        static::assertCount(2, df()->read($extractor)->limit(2)->fetch()->toArray());
    }

    public function test_partition_columns_are_not_leaking_between_streams(): void
    {
        $rows = df()
            ->read(from_xml(__DIR__ . '/../../../Fixtures/cross_stream/*/file.xml', 'root/item'))
            ->fetch()
            ->toArray();

        static::assertSame(['node', 'date'], array_keys($rows[0]));
        static::assertSame('2026-01-01', $rows[0]['date']);
        static::assertSame(['node', 'date'], array_keys($rows[1]));
        static::assertNull($rows[1]['date']);
    }

    public function test_reading_deep_xml(): void
    {
        static::assertSame(
            5,
            df()
                ->read(from_xml(__DIR__ . '/../../../Fixtures/deepest_items_flat.xml', 'root/items/item/deep'))
                ->fetch()
                ->count(),
        );
    }

    public function test_reading_xml(): void
    {
        static::assertSame(
            1,
            df()
                ->read(from_xml(__DIR__ . '/../../../Fixtures/simple_items.xml'))
                ->fetch()
                ->count(),
        );
    }

    public function test_reading_xml_each_collection_item(): void
    {
        static::assertXmlStringEqualsXmlString(
            <<<'XML'
                <item item_attribute_01="1">
                  <id id_attribute_01="1">1</id>
                </item>
                XML,
            type_string()->cast(
                df()
                    ->read(from_xml(__DIR__ . '/../../../Fixtures/simple_items_flat.xml', 'root/items/item'))
                    ->fetch()
                    ->column('node')
                    ->value(0),
            ),
        );

        static::assertXmlStringEqualsXmlString(
            <<<'XML'
                <item item_attribute_01="5">
                  <id id_attribute_01="5">5</id>
                </item>
                XML,
            type_string()->cast(
                df()
                    ->read(from_xml(__DIR__ . '/../../../Fixtures/simple_items_flat.xml', 'root/items/item'))
                    ->fetch()
                    ->column('node')
                    ->value(4),
            ),
        );
    }

    public function test_reading_xml_from_path(): void
    {
        static::assertXmlStringEqualsXmlString(
            <<<'XML'
                <items items_attribute_01="1" items_attribute_02="2">
                    <item item_attribute_01="1">
                        <id id_attribute_01="1">1</id>
                    </item>
                    <item item_attribute_01="2">
                        <id id_attribute_01="2">2</id>
                    </item>
                    <item item_attribute_01="3">
                        <id id_attribute_01="3">3</id>
                    </item>
                    <item item_attribute_01="4">
                        <id id_attribute_01="4">4</id>
                    </item>
                    <item item_attribute_01="5">
                        <id id_attribute_01="5">5</id>
                    </item>
                </items>
                XML,
            type_string()->cast(
                df()
                    ->read(from_xml(__DIR__ . '/../../../Fixtures/simple_items.xml', 'root/items'))
                    ->fetch()
                    ->column('node')
                    ->value(0),
            ),
        );
    }

    public function test_reading_xml_with_ancestor_namespace_declaration(): void
    {
        $rows = df()
            ->read(from_xml(__DIR__ . '/../../../Fixtures/namespaced_feed.xml', 'feed/entry'))
            ->withColumn('title', ref('node')->xpath('/entry/g:title')->domElementValue())
            ->fetch();

        static::assertSame(['Product 1', 'Product 2'], [
            $rows->column('title')->value(0),
            $rows->column('title')->value(1),
        ]);

        $node = type_string()->cast($rows->column('node')->value(0));

        static::assertStringContainsString('xmlns:g="http://base.google.com/ns/1.0"', $node);
        static::assertStringContainsString('xmlns:c="http://example.com/custom"', $node);
    }

    public function test_reading_xml_with_default_namespace_declaration(): void
    {
        static::assertStringContainsString(
            'xmlns="http://example.com/default"',
            type_string()->cast(
                df()
                    ->read(from_xml(__DIR__ . '/../../../Fixtures/namespaced_default.xml', 'feed/entry'))
                    ->fetch()
                    ->column('node')
                    ->value(0),
            ),
        );
    }

    public function test_reading_xml_with_multi_ancestor_namespace_merge(): void
    {
        $node = type_string()->cast(
            df()
                ->read(from_xml(__DIR__ . '/../../../Fixtures/namespaced_multi_ancestor.xml', 'feed/group/entry'))
                ->fetch()
                ->column('node')
                ->value(0),
        );

        static::assertStringContainsString('xmlns:a="http://example.com/a"', $node);
        static::assertStringContainsString('xmlns:b="http://example.com/b"', $node);
    }

    public function test_reading_xml_with_namespace_on_captured_root(): void
    {
        $rows = df()
            ->read(from_xml(__DIR__ . '/../../../Fixtures/namespaced_on_captured_root.xml', 'feed/entry'))
            ->withColumn('title', ref('node')->xpath('/entry/g:title')->domElementValue())
            ->fetch();

        static::assertSame('Product 1', $rows->column('title')->value(0));
        static::assertStringContainsString(
            'xmlns:g="http://base.google.com/ns/1.0"',
            type_string()->cast($rows->column('node')->value(0)),
        );
    }

    public function test_reading_xml_with_prefixed_attribute(): void
    {
        $node = type_string()->cast(
            df()
                ->read(from_xml(__DIR__ . '/../../../Fixtures/namespaced_prefixed_attribute.xml', 'feed/entry'))
                ->fetch()
                ->column('node')
                ->value(0),
        );

        static::assertStringContainsString('xmlns:g="http://base.google.com/ns/1.0"', $node);
        static::assertStringContainsString('xml:lang="en"', $node);
        static::assertStringContainsString('g:priority="high"', $node);
    }

    public function test_reading_xml_with_schema(): void
    {
        $rows = df()
            ->read(from_xml(__DIR__ . '/../../../Fixtures/simple_items.xml')->withSchema(schema(
                xml_schema('node'),
                xml_schema('missing', nullable: true),
            )))
            ->fetch()
            ->toArray();

        foreach ($rows as $row) {
            static::assertNotSame([], $row);
            static::assertNotNull($row['node']);
            static::assertNull($row['missing']);
        }
    }

    /**
     * b57: the document has no such node, so every row would carry a null under a NOT NULL
     * declaration.
     */
    public function test_reading_xml_refuses_a_not_null_column_the_document_lacks(): void
    {
        $this->expectException(SchemaMismatchException::class);
        $this->expectExceptionMessageIsOrContains(
            'column "missing" (row 0) declared by the schema is missing from the row',
        );

        df()
            ->read(from_xml(__DIR__ . '/../../../Fixtures/simple_items.xml')->withSchema(schema(
                xml_schema('node'),
                xml_schema('missing'),
            )))
            ->fetch();
    }

    public function test_reading_xml_with_shadowed_namespace_declaration(): void
    {
        $node = type_string()->cast(
            df()
                ->read(from_xml(__DIR__ . '/../../../Fixtures/namespaced_nested.xml', 'feed/group/entry'))
                ->fetch()
                ->column('node')
                ->value(0),
        );

        static::assertStringContainsString('xmlns:g="http://example.com/override"', $node);
        static::assertStringContainsString('xmlns:x="http://example.com/extra"', $node);
        static::assertStringNotContainsString('http://base.google.com/ns/1.0', $node);
    }

    public function test_reading_xml_with_sibling_namespace_isolation(): void
    {
        $rows = df()
            ->read(from_xml(__DIR__ . '/../../../Fixtures/namespaced_sibling_isolation.xml', 'feed/entry'))
            ->fetch()
            ->toArray();

        $firstNode = type_string()->cast($rows[0]['node']);
        $secondNode = type_string()->cast($rows[1]['node']);

        static::assertStringContainsString('xmlns:g="http://example.com/first"', $firstNode);
        static::assertStringNotContainsString('xmlns:g', $secondNode);
        static::assertStringNotContainsString('http://example.com/first', $secondNode);
    }

    public function test_reading_xml_without_namespaces_is_unchanged(): void
    {
        static::assertXmlStringEqualsXmlString(
            <<<'XML'
                <item item_attribute_01="1">
                  <id id_attribute_01="1">1</id>
                </item>
                XML,
            type_string()->cast(
                df()
                    ->read(from_xml(__DIR__ . '/../../../Fixtures/simple_items_flat.xml', 'root/items/item'))
                    ->fetch()
                    ->column('node')
                    ->value(0),
            ),
        );
    }

    public function test_schema_appends_the_metadata_column(): void
    {
        static::assertEquals(
            schema(xml_schema('node'), str_schema('_input_file_uri')),
            from_xml(__DIR__ . '/../../../Fixtures/flow_orders.xml')->withMetadataColumns(true)->schema(),
        );
    }

    public function test_schema_defaults_to_a_single_node_column(): void
    {
        static::assertEquals(
            schema(xml_schema('node')),
            from_xml(__DIR__ . '/../../../Fixtures/flow_orders.xml')->schema(),
        );
    }

    public function test_schema_is_the_declared_one(): void
    {
        static::assertEquals(
            schema(str_schema('node')),
            from_xml(__DIR__ . '/../../../Fixtures/flow_orders.xml')->withSchema(schema(str_schema('node')))->schema(),
        );
    }

    public function test_a_schema_without_the_node_column_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'from_xml() reads every matched element into the "node" column, the schema declares no such column: name',
        );

        from_xml(__DIR__ . '/../../../Fixtures/flow_orders.xml')->withSchema(schema(str_schema('name')));
    }

    public function test_signal_stop(): void
    {
        $generator = FlowTestCase::extracted(
            from_xml(path_real(__DIR__ . '/../../../Fixtures/flow_orders.xml'))->withXMLNodePath('root/row'),
            flow_context(config())->backend(),
            new Criteria(),
        );

        static::assertTrue($generator->valid());
        $generator->next();
        static::assertTrue($generator->valid());
        $generator->next();
        static::assertTrue($generator->valid());
        $generator->send(Signal::STOP);
        static::assertFalse($generator->valid());
    }

    public function test_signal_stop_on_the_first_file_tail_batch_skips_the_remaining_files(): void
    {
        $generator = FlowTestCase::extracted(
            from_xml(__DIR__ . '/../../../Fixtures/cross_stream/*/file.xml', 'root/item')->withBatchSize(10),
            flow_context(config())->backend(),
            new Criteria(),
        );

        static::assertTrue($generator->valid());
        $generator->send(Signal::STOP);
        static::assertFalse($generator->valid());
    }

    public function test_limit_reached_on_the_first_file_tail_batch_skips_the_remaining_files(): void
    {
        static::assertCount(1, ExtractedRows::of(
            from_xml(__DIR__ . '/../../../Fixtures/cross_stream/*/file.xml', 'root/item')->withBatchSize(10),
            criteria: new Criteria(1),
        ));
    }

    public function test_is_repeatable(): void
    {
        static::assertTrue(
            from_xml(path_real(__DIR__ . '/../../../Fixtures/flow_orders.xml'), 'root/row')->isRepeatable(),
        );
    }

    public function test_a_limited_read_closes_its_stream(): void
    {
        $filesystem = new RecordingFilesystem(native_local_filesystem());
        $extractor = new XMLParserExtractor(path_real(__DIR__ . '/../../../Fixtures/simple_items.xml'), $filesystem)
            ->withXMLNodePath('root/items/item')
            ->withBatchSize(1);

        foreach (FlowTestCase::extracted(
            $extractor,
            flow_context(config())->backend(),
            new Criteria(limit: 1),
        ) as $_rows) {
        }

        static::assertContains('closeSource', $filesystem->calls);
    }

    public function test_a_failed_read_leaves_nothing_behind_for_the_next_read(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://items.xml');
        $filesystem->writeTo($path)->append('<root><item><id>1</id></item><item><id>2</id></wrong></root>')->close();
        $extractor = from_xml($path, 'root/item', $filesystem);

        $thrown = null;

        try {
            ExtractedRows::of($extractor);
        } catch (RuntimeException $e) {
            $thrown = $e;
        }

        static::assertInstanceOf(RuntimeException::class, $thrown);

        $filesystem
            ->writeTo($path)
            ->append((string) file_get_contents(__DIR__ . '/../../../Fixtures/one_line_items.xml'))
            ->close();

        static::assertCount(10, ExtractedRows::of($extractor));
    }

    public function test_a_read_stopped_at_a_batch_leaves_nothing_behind_for_the_next_read(): void
    {
        $extractor = from_xml(__DIR__ . '/../../../Fixtures/one_line_items.xml', 'root/item')->withBatchSize(1);

        FlowTestCase::extracted($extractor, flow_context(config())->backend(), new Criteria())->send(Signal::STOP);

        static::assertCount(10, ExtractedRows::of($extractor));
    }

    public function test_a_read_stopped_inside_an_element_leaves_nothing_behind_for_the_next_read(): void
    {
        // 35 bytes end right after the second <item> opens, so the read stops mid-capture
        $extractor = from_xml(__DIR__ . '/../../../Fixtures/one_line_items.xml', 'root/item')
            ->withBatchSize(1)
            ->withBufferSize(35);

        FlowTestCase::extracted($extractor, flow_context(config())->backend(), new Criteria())->send(Signal::STOP);

        static::assertEquals(
            ExtractedRows::of(from_xml(__DIR__ . '/../../../Fixtures/one_line_items.xml', 'root/item')),
            ExtractedRows::of($extractor),
        );
    }

    public function test_a_stopped_read_closes_its_stream(): void
    {
        $filesystem = new RecordingFilesystem(native_local_filesystem());
        $generator = FlowTestCase::extracted(
            new XMLParserExtractor(path_real(__DIR__ . '/../../../Fixtures/simple_items.xml'), $filesystem)
                ->withXMLNodePath('root/items/item')
                ->withBatchSize(1),
            flow_context(config())->backend(),
            new Criteria(),
        );

        static::assertTrue($generator->valid());

        $generator->send(Signal::STOP);

        static::assertContains('closeSource', $filesystem->calls);
    }

    public function test_it_declares_the_listed_byte_total_exactly(): void
    {
        $statistics = from_xml(
            path('memory://dir/*.xml'),
            filesystem: MemoryFiles::with(['memory://dir/a.xml' => 'abcdefghij', 'memory://dir/b.xml' => 'abcde']),
        )->statistics();

        static::assertEquals(Cardinality::exact(15), $statistics->size);
        static::assertEquals(Cardinality::unknown(), $statistics->rows);
    }

    public function test_a_member_without_a_size_makes_the_size_unknown(): void
    {
        static::assertEquals(
            Cardinality::unknown(),
            from_xml(
                path('memory://dir/*.xml'),
                filesystem: new UnsizedFilesystem(MemoryFiles::with([
                    'memory://dir/a.xml' => 'abcdefghij',
                    'memory://dir/b.xml' => 'abcde',
                ]), ['memory://dir/b.xml']),
            )->statistics()->size,
        );
    }

    public function test_the_listing_is_read_once(): void
    {
        $filesystem = new CountingFilesystem(MemoryFiles::with([
            'memory://dir/a.xml' => 'abcdefghij',
            'memory://dir/b.xml' => 'abcde',
        ]));
        $extractor = from_xml(path('memory://dir/*.xml'), filesystem: $filesystem);

        $extractor->statistics();
        $extractor->statistics();

        static::assertSame(1, $filesystem->listCalls);
    }

    public function test_extract_builds_through_the_config_backend(): void
    {
        $backend = new SpyBackend();

        iterator_to_array(
            FlowTestCase::extracted(
                from_xml(path_real(__DIR__ . '/../../../Fixtures/one_line_items.xml'))->withXMLNodePath('root/item'),
                flow_context(config_builder()->backend($backend)->build())->backend(),
                new Criteria(),
            ),
            false,
        );

        static::assertGreaterThanOrEqual(1, $backend->builders());
    }

    public function test_partition_schema_is_the_partition_block_of_the_read_schema(): void
    {
        $memory = memory_filesystem();

        df()
            ->read(from_array(
                [
                    ['date' => new DateTimeImmutable('2026-10-01 00:00:00 UTC'), 'text' => 'a'],
                    ['date' => new DateTimeImmutable('2026-10-02 00:00:00 UTC'), 'text' => 'b'],
                ],
                schema(datetime_schema('date'), str_schema('text')),
            ))
            ->write(to_xml(path('memory://var/xml/file.xml'), filesystem: $memory)->partitionBy(
                'date',
                writeColumns: true,
            ))
            ->run();

        $extractor = from_xml(path('memory://var/xml/**/*.xml'), 'rows/row', filesystem: $memory);

        static::assertEquals($extractor->schema()->keep('date'), $extractor->partitionSchema());
    }

    public function test_extract_split_stops_on_the_stop_signal(): void
    {
        $extractor = from_xml(__DIR__ . '/../../../Fixtures/flow_orders.xml', 'root/row');
        $extractor->withBatchSize(1);
        $generator = FlowTestCase::extracted(
            $extractor,
            flow_context()->backend(),
            new Criteria()->withSplit($extractor->splits(new Criteria(), 1)[0]),
        );
        $totalRows = 0;

        foreach ($generator as $rows) {
            $totalRows += $rows->count();
            $generator->send(Signal::STOP);
        }

        static::assertSame(1, $totalRows);
    }

    public function test_splits_cover_every_row_exactly_once(): void
    {
        static::assertSame(
            [1, 1],
            SplitCoverage::rowCountPerSplit(
                from_xml(__DIR__ . '/../../../Fixtures/cross_stream/*/file.xml', 'root/item'),
                flow_context(),
                1,
            ),
        );
    }

    public function test_splits_preserve_source_order(): void
    {
        static::assertEquals(
            ExtractedRows::of(from_xml(__DIR__ . '/../../../Fixtures/cross_stream/*/file.xml', 'root/item')),
            SplitCoverage::rowsFromSplits(
                from_xml(__DIR__ . '/../../../Fixtures/cross_stream/*/file.xml', 'root/item'),
                flow_context(),
                1,
            ),
        );
    }

    public function test_a_pushed_path_filter_prunes_the_files_splits_are_cut_from(): void
    {
        $extractor = from_xml(__DIR__ . '/../../../Fixtures/cross_stream/*/file.xml', 'root/item');

        static::assertEquals(
            [new FileSplit($extractor->sources()[0], 0, null)],
            $extractor->splits(new Criteria()->withPathFilter(new RejectingFilter()), 1),
        );
    }
}
