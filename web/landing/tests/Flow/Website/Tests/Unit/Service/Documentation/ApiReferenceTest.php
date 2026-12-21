<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Unit\Service\Documentation;

use Flow\Website\Model\Documentation\DSLDefinition;
use Flow\Website\Tests\Mother\ApiReferenceMother;
use PHPUnit\Framework\TestCase;

use function array_column;
use function array_map;
use function base64_encode;
use function implode;

final class ApiReferenceTest extends TestCase
{
    public function test_types_are_grouped_by_namespace(): void
    {
        $reference = ApiReferenceMother::fixture();

        static::assertSame(
            [
                'Flow\ETL' => ['Flow\ETL\Flow'],
                'Flow\ETL\API' => ['Flow\ETL\API\DataFrame', 'Flow\ETL\API\Pipeline'],
                'Flow\ETL\API\Pipe' => ['Flow\ETL\API\Pipe\FilterStep'],
                'Flow\ETL\Join' => ['Flow\ETL\Join\Join'],
            ],
            array_map(static fn(array $types): array => array_column(
                $types,
                'name',
            ), $reference->typesByNamespace('flow-php/etl')),
        );
    }

    public function test_packages_list_root_namespace_and_type_count_of_every_package_with_api(): void
    {
        static::assertSame(
            [
                [
                    'name' => 'flow-php/etl',
                    'namespace' => 'Flow\\ETL',
                    'types' => 5,
                    'functions' => 2,
                    'description' => 'PHP ETL - Extract Transform Load - Data processing framework',
                    'kind' => 'core',
                    'technologies' => [],
                    'documentation' => '/documentation/components/core/core',
                ],
                [
                    'name' => 'flow-php/symfony-telemetry-bundle',
                    'namespace' => 'Flow\\Bridge\\Symfony\\TelemetryBundle',
                    'types' => 1,
                    'functions' => 1,
                    'description' => null,
                    'kind' => 'bridge',
                    'technologies' => ['Symfony', 'OpenTelemetry'],
                    'documentation' => '/documentation/components/bridges/symfony-telemetry-bundle',
                ],
            ],
            ApiReferenceMother::fixture()->packages(),
        );
    }

    public function test_functions_belong_to_the_package_whose_path_prefixes_their_file(): void
    {
        $reference = ApiReferenceMother::fixture();

        static::assertSame(2, $reference->functionCount('flow-php/etl'));
        static::assertSame(1, $reference->functionCount('flow-php/dremel'));
        static::assertSame(0, $reference->functionCount('flow-php/missing'));
    }

    public function test_pages_list_every_package_page_and_type_page(): void
    {
        static::assertSame(
            [
                '',
                'package/flow-php/etl',
                'package/flow-php/symfony-telemetry-bundle',
                'type/flow.etl.flow',
                'type/flow.etl.api.pipeline',
                'type/flow.etl.api.dataframe',
                'type/flow.etl.api.pipe.filterstep',
                'type/flow.etl.join.join',
                'type/flow.bridge.symfony.telemetrybundle.telemetrybundle',
                'namespace/flow.bridge.symfony.telemetrybundle',
                'namespace/flow.dsl',
                'namespace/flow.etl',
                'namespace/flow.etl.api',
                'namespace/flow.etl.api.pipe',
                'namespace/flow.etl.join',
            ],
            ApiReferenceMother::fixture()->pages(),
        );
    }

    public function test_address_maps_every_kind_of_id_to_its_page(): void
    {
        $reference = ApiReferenceMother::reverse();

        static::assertSame('/documentation/api/package/flow-php/etl/', $reference->address('flow-php/etl'));
        static::assertSame('/documentation/api/namespace/flow.etl.io/', $reference->address('\\Flow\\ETL\\IO\\'));
        static::assertSame(
            '/documentation/api/type/flow.etl.io.loader/',
            $reference->address('\\Flow\\ETL\\IO\\Loader'),
        );
        static::assertSame(
            '/documentation/api/type/flow.etl.io.loaderfactory/#method_csv',
            $reference->address('\\Flow\\ETL\\IO\\LoaderFactory::csv()'),
        );
        static::assertSame(
            '/documentation/api/namespace/flow.etl.dsl/#function_to_memory',
            $reference->address('\\Flow\\ETL\\DSL\\to_memory()'),
        );
        static::assertNull($reference->address('\\Flow\\ETL\\IO\\Loader\\'));
        static::assertNull($reference->address('\\Flow\\ETL\\IO\\LoaderFactory::missing()'));
        static::assertNull($reference->address('flow-php/dremel'));
        static::assertNull($reference->address('\\Flow\\Unknown'));
    }

    public function test_anchor_keeps_the_member_name_case(): void
    {
        $reference = ApiReferenceMother::reverse();

        static::assertSame('method_create', $reference->anchor('\\Flow\\ETL\\IO\\MemoryLoader::create()'));
        static::assertSame('function_to_memory', $reference->anchor('\\Flow\\ETL\\DSL\\to_memory()'));
        static::assertNull($reference->anchor('\\Flow\\ETL\\IO\\MemoryLoader'));
    }

    public function test_id_at_resolves_a_slug_of_each_route(): void
    {
        $reference = ApiReferenceMother::reverse();

        static::assertSame('\\Flow\\ETL\\IO\\LoaderFactory', $reference->idAt('type', 'flow.etl.io.loaderfactory'));
        static::assertSame('\\Flow\\ETL\\IO\\', $reference->idAt('namespace', 'flow.etl.io'));
        static::assertSame('flow-php/etl', $reference->idAt('package', 'flow-php/etl'));
        static::assertNull($reference->idAt('type', 'Flow.ETL.IO.LoaderFactory'));
        static::assertNull($reference->idAt('namespace', 'flow.etl.io.loaderfactory'));
        static::assertNull($reference->idAt('package', 'flow-php/dremel'));
    }

    public function test_doc_sections_of_a_description_only(): void
    {
        static::assertSame(
            [
                'description' => ['Reads rows.', 'Second paragraph.'],
                'blocks' => [
                    ['kind' => 'text', 'text' => 'Reads rows.'],
                    ['kind' => 'text', 'text' => 'Second paragraph.'],
                ],
                'tags' => [],
                'aliases' => [],
            ],
            ApiReferenceMother::fixture()->docSections(base64_encode(
                "/**\n * Reads rows.\n *\n * Second paragraph.\n */",
            )),
        );
    }

    public function test_doc_sections_split_description_and_tags(): void
    {
        static::assertSame(
            [
                'description' => ['Old reader.'],
                'blocks' => [['kind' => 'text', 'text' => 'Old reader.']],
                'tags' => [
                    ['name' => 'param', 'variable' => '$limit', 'text' => 'int rows to read'],
                    ['name' => 'deprecated', 'variable' => '', 'text' => 'use read()'],
                    ['name' => 'lazy', 'variable' => '', 'text' => ''],
                ],
                'aliases' => [],
            ],
            ApiReferenceMother::fixture()->docSections(base64_encode(
                "/**\n * Old reader.\n *\n * @param int \$limit rows to read\n * @deprecated use read()\n * @lazy\n */",
            )),
        );
    }

    public function test_doc_sections_join_a_tag_that_continues_on_the_next_line(): void
    {
        static::assertSame(
            [
                'description' => [],
                'blocks' => [],
                'tags' => [
                    ['name' => 'return', 'variable' => '', 'text' => 'list<Row> rows read'],
                    ['name' => 'throws', 'variable' => '', 'text' => 'RuntimeException'],
                ],
                'aliases' => [],
            ],
            ApiReferenceMother::fixture()->docSections(base64_encode(
                "/**\n * @return list<Row>\n *   rows read\n * @throws RuntimeException\n */",
            )),
        );
    }

    public function test_alias_tags_split_the_name_from_the_definition(): void
    {
        static::assertSame(
            [
                [
                    'name' => 'type',
                    'variable' => 'RowShape',
                    'text' => 'array{id: int} one row',
                    'anchor' => 'alias_rowshape',
                ],
                ['name' => 'import-type', 'variable' => 'Options', 'text' => 'Config', 'anchor' => 'alias_options'],
                ['name' => 'template', 'variable' => 'T', 'text' => '', 'anchor' => 'template_t'],
                [
                    'name' => 'template-covariant',
                    'variable' => 'TKey',
                    'text' => 'array-key',
                    'anchor' => 'template_tkey',
                ],
            ],
            ApiReferenceMother::fixture()->docSections(base64_encode(
                "/**\n * @type RowShape = array{id: int} one row\n * @import-type Options from Config\n"
                . " * @template T\n * @template-covariant TKey of array-key\n */",
            ))['aliases'],
        );
    }

    public function test_linked_aliases_separate_the_type_from_its_description(): void
    {
        $reference = ApiReferenceMother::fixture();
        $aliases = $reference->linkedDocSections(
            $reference->docSections(base64_encode(
                "/**\n * @type RowShape = array<string, Flow> one row\n * @template T\n */",
            )),
            [],
            'Flow\\ETL',
            'flow-php/etl',
        )['aliases'];

        static::assertSame('array<string, Flow>', implode('', array_column($aliases[0]['type_segments'], 'text')));
        static::assertSame(
            ['/documentation/api/type/flow.etl.flow/'],
            array_values(array_filter(array_column($aliases[0]['type_segments'], 'url'))),
        );
        static::assertSame('one row', implode('', array_column($aliases[0]['text_segments'], 'text')));
        static::assertSame([], $aliases[1]['type_segments']);
    }

    public function test_supertype_arguments_are_keyed_by_short_name(): void
    {
        $reference = ApiReferenceMother::fixture();
        $arguments = $reference->supertypeArguments(
            $reference->linkedDocSections(
                $reference->docSections(base64_encode(
                    "/**\n * @implements Type<array<TKey, Flow>>\n * @extends \\IteratorAggregate<int, string>\n"
                    . " * @implements Plain\n * @see Type<int>\n */",
                )),
                [],
                'Flow\\ETL',
                'flow-php/etl',
                ['TKey' => ['url' => '#template_tkey', 'definition' => 'template TKey']],
            )['tags'],
        );

        static::assertSame(['Type', 'IteratorAggregate'], array_keys($arguments));
        static::assertSame('<array<TKey, Flow>>', implode('', array_column($arguments['Type'], 'text')));
        static::assertSame(
            ['#template_tkey', '/documentation/api/type/flow.etl.flow/'],
            array_values(array_filter(array_column($arguments['Type'], 'url'))),
        );
        static::assertSame('<int, string>', implode('', array_column($arguments['IteratorAggregate'], 'text')));
    }

    public function test_alias_links_point_at_the_row_that_declares_the_alias(): void
    {
        $reference = ApiReferenceMother::fixture();

        static::assertSame([], $reference->aliasLinks('Flow\\Missing'));
        static::assertSame(
            [
                'FlowShape' => ['url' => '#alias_flowshape', 'definition' => 'FlowShape = array{name: string}'],
                'T' => ['url' => '#template_t', 'definition' => 'template T of object'],
            ],
            $reference->aliasLinks('Flow\\ETL\\Flow'),
        );
        static::assertSame(
            ['FlowShape' => [
                'url' => '/documentation/api/type/flow.etl.flow/#alias_flowshape',
                'definition' => 'FlowShape = array{name: string}',
            ]],
            $reference->aliasLinks('Flow\\ETL\\API\\Pipeline'),
        );
    }

    public function test_doc_sections_put_alias_tags_under_their_own_key(): void
    {
        $sections = ApiReferenceMother::fixture()->docSections(base64_encode(
            "/**\n * @type RowShape = array{id: int}\n * @template T\n * @param int \$limit rows to read\n */",
        ));

        static::assertSame(['type', 'template'], array_column($sections['aliases'], 'name'));
        static::assertSame(['param'], array_column($sections['tags'], 'name'));
    }

    public function test_doc_sections_of_no_doc_comment(): void
    {
        static::assertSame(
            ['description' => [], 'blocks' => [], 'tags' => [], 'aliases' => []],
            ApiReferenceMother::fixture()->docSections(null),
        );
    }

    public function test_doc_sections_keep_an_indented_table_after_text_as_a_pre_block(): void
    {
        static::assertSame(
            [
                ['kind' => 'text', 'text' => 'Before:'],
                ['kind' => 'pre', 'text' => "+--+--+\n|id| a|\n+--+--+"],
                ['kind' => 'text', 'text' => 'After.'],
            ],
            ApiReferenceMother::fixture()->docSections(base64_encode(
                "/**\n * Before:\n *   +--+--+\n *   |id| a|\n *   +--+--+\n *\n * After.\n */",
            ))['blocks'],
        );
    }

    public function test_doc_sections_keep_a_code_fence_as_a_pre_block(): void
    {
        static::assertSame(
            [
                ['kind' => 'text', 'text' => 'Example:'],
                ['kind' => 'pre', 'text' => "if (\$a) {\n    run();\n}"],
            ],
            ApiReferenceMother::fixture()->docSections(base64_encode(
                "/**\n * Example:\n *\n * ```php\n * if (\$a) {\n *     run();\n * }\n * ```\n */",
            ))['blocks'],
        );
    }

    public function test_doc_sections_turn_marked_lines_into_a_list_block(): void
    {
        static::assertSame(
            [
                ['kind' => 'text', 'text' => 'Options:'],
                ['kind' => 'list', 'text' => "MySQLInsertOptions\nPostgreSQLInsertOptions which\nSqliteInsertOptions"],
                ['kind' => 'text', 'text' => 'Pick one.'],
            ],
            ApiReferenceMother::fixture()->docSections(base64_encode(
                "/**\n * Options:\n *\n *  - MySQLInsertOptions\n *  - PostgreSQLInsertOptions\n *    which\n *  - SqliteInsertOptions\n *\n * Pick one.\n */",
            ))['blocks'],
        );
    }

    public function test_root_namespace_is_the_shared_prefix(): void
    {
        $reference = ApiReferenceMother::fixture();

        static::assertSame('Flow\ETL', $reference->rootNamespace('flow-php/etl'));
        static::assertSame(
            'Flow\Bridge\Symfony\TelemetryBundle',
            $reference->rootNamespace('flow-php/symfony-telemetry-bundle'),
        );
    }

    public function test_namespace_node_lists_direct_children_with_counts_of_everything_below(): void
    {
        $reference = ApiReferenceMother::fixture();

        static::assertSame(
            [
                'namespace' => 'Flow\ETL',
                'count' => 5,
                'children' => [
                    ['segment' => 'API', 'namespace' => 'Flow\ETL\API', 'count' => 3],
                    ['segment' => 'Join', 'namespace' => 'Flow\ETL\Join', 'count' => 1],
                ],
            ],
            $reference->namespaceNode('flow-php/etl', 'Flow\ETL'),
        );
        static::assertSame(
            [
                'namespace' => 'Flow\ETL\API',
                'count' => 3,
                'children' => [['segment' => 'Pipe', 'namespace' => 'Flow\ETL\API\Pipe', 'count' => 1]],
            ],
            $reference->namespaceNode('flow-php/etl', 'Flow\ETL\API'),
        );
        static::assertNull($reference->namespaceNode('flow-php/etl', 'Flow\Missing'));
        static::assertNull($reference->namespaceNode('flow-php/etl', 'Flow'));
    }

    public function test_namespace_types_are_sorted_by_name(): void
    {
        static::assertSame(
            ['Flow\ETL\API\DataFrame', 'Flow\ETL\API\Pipeline'],
            array_column(ApiReferenceMother::fixture()->typesByNamespace('flow-php/etl')['Flow\ETL\API'], 'name'),
        );
    }

    public function test_implementers_are_transitive_and_concrete(): void
    {
        $reference = ApiReferenceMother::reverse();

        static::assertSame(
            ['Flow\\ETL\\Adapter\\CSV\\CSVLoader', 'Flow\\ETL\\IO\\MemoryLoader'],
            $reference->implementersOf('Flow\\ETL\\IO\\Loader'),
        );
        static::assertSame(
            ['Flow\\ETL\\Adapter\\CSV\\CSVLoader'],
            $reference->implementersOf('Flow\\ETL\\IO\\AbstractLoader'),
        );
        static::assertSame([], $reference->implementersOf('Flow\\ETL\\Adapter\\CSV\\CSVLoader'));
    }

    public function test_returned_by_lists_methods_of_other_types(): void
    {
        $reference = ApiReferenceMother::reverse();

        static::assertSame(
            [['type' => 'Flow\\ETL\\IO\\LoaderFactory', 'method' => 'memory']],
            $reference->returnedBy('Flow\\ETL\\IO\\MemoryLoader'),
        );
        static::assertSame([], $reference->returnedBy('Flow\\ETL\\IO\\Loader'));
    }

    public function test_created_by_matches_dsl_return_type_with_a_package(): void
    {
        $reference = ApiReferenceMother::reverse();

        static::assertSame(
            ['to_memory'],
            array_map(
                static fn(DSLDefinition $definition): string => $definition->name(),
                $reference->createdBy('Flow\\ETL\\IO\\MemoryLoader'),
            ),
        );
        static::assertSame([], $reference->createdBy('Flow\\ETL\\IO\\Loader'));
    }

    public function test_thrown_by_matches_fqn_and_same_package_short_name(): void
    {
        $reference = ApiReferenceMother::reverse();

        static::assertSame(
            [['type' => 'Flow\\ETL\\IO\\LoaderFactory', 'method' => 'memory']],
            $reference->thrownBy('Flow\\ETL\\Exception\\InvalidArgumentException'),
        );
        static::assertSame(
            [['type' => 'Flow\\ETL\\IO\\LoaderFactory', 'method' => 'csv']],
            $reference->thrownBy('Flow\\ETL\\Exception\\RuntimeException'),
        );
        static::assertSame([], $reference->thrownBy('Flow\\Parquet\\Exception\\RuntimeException'));
    }

    public function test_resolve_type_name_follows_signature_namespace_package_then_reference(): void
    {
        $reference = ApiReferenceMother::fixture();

        static::assertSame('Other\\Join', $reference->resolveTypeName(
            'Join',
            ['Join' => 'Other\\Join'],
            'Flow\\ETL',
            'flow-php/etl',
        ));
        static::assertSame('Flow\\ETL\\Flow', $reference->resolveTypeName('\\Flow\\ETL\\Flow', [], 'Elsewhere', null));
        static::assertSame('Flow\\ETL\\API\\DataFrame', $reference->resolveTypeName(
            'DataFrame',
            [],
            'Flow\\ETL\\API',
            'flow-php/etl',
        ));
        static::assertSame('Flow\\ETL\\Join\\Join', $reference->resolveTypeName(
            'Join',
            [],
            'Flow\\ETL\\API',
            'flow-php/etl',
        ));
        static::assertSame('Flow\\Bridge\\Symfony\\TelemetryBundle\\TelemetryBundle', $reference->resolveTypeName(
            'TelemetryBundle',
            [],
            'Flow\\ETL',
            'flow-php/etl',
        ));
        static::assertNull($reference->resolveTypeName('Missing', [], 'Flow\\ETL', 'flow-php/etl'));
    }

    public function test_page_address_follows_the_id_form(): void
    {
        $reference = ApiReferenceMother::reverse();

        static::assertSame('/documentation/api/package/flow-php/etl/', $reference->address('flow-php/etl'));
        static::assertSame('/documentation/api/namespace/flow.etl.io/', $reference->address('\\Flow\\ETL\\IO\\'));
        static::assertSame(
            '/documentation/api/type/flow.etl.io.loader/',
            $reference->address('\\Flow\\ETL\\IO\\Loader'),
        );
    }

    public function test_type_returns_a_type_only_when_its_package_has_a_reference(): void
    {
        $reference = ApiReferenceMother::fixture();

        static::assertSame(
            'Flow\\ETL\\API\\DataFrame',
            $reference->type('\\Flow\\ETL\\API\\DataFrame')['name'] ?? null,
        );
        static::assertNull($reference->type('\\Flow\\Dremel\\Shredder'));
        static::assertNull($reference->type('\\Flow\\Unknown'));
    }

    public function test_property_constant_and_case_ids_have_anchors_and_addresses(): void
    {
        $reference = ApiReferenceMother::fixture();

        static::assertSame('property_config', $reference->anchor('\\Flow\\ETL\\Flow::$config'));
        static::assertSame('constant_version', $reference->anchor('\\Flow\\ETL\\Flow::VERSION'));
        static::assertSame('case_left', $reference->anchor('\\Flow\\ETL\\Join\\Join::left'));
        static::assertSame(
            '/documentation/api/type/flow.etl.flow/#property_config',
            $reference->address('\\Flow\\ETL\\Flow::$config'),
        );
        static::assertSame(
            '/documentation/api/type/flow.etl.flow/#constant_version',
            $reference->address('\\Flow\\ETL\\Flow::VERSION'),
        );
        static::assertSame(
            '/documentation/api/type/flow.etl.join.join/#case_left',
            $reference->address('\\Flow\\ETL\\Join\\Join::left'),
        );
    }

    public function test_backtick_type_name_links_to_its_page(): void
    {
        static::assertSame(
            [[
                'text' => 'Loader',
                'url' => '/documentation/api/type/flow.etl.io.loader/',
                'fqn' => 'Flow\\ETL\\IO\\Loader',
            ]],
            self::textSegments('`Loader`'),
        );
    }

    public function test_type_method_call_links_to_its_anchor(): void
    {
        static::assertSame(
            [[
                'text' => 'LoaderFactory::csv()',
                'url' => '/documentation/api/type/flow.etl.io.loaderfactory/#method_csv',
                'fqn' => 'Flow\\ETL\\IO\\LoaderFactory',
            ]],
            self::textSegments('LoaderFactory::csv()'),
        );
    }

    public function test_see_tag_naming_a_function_links_to_its_card(): void
    {
        static::assertSame(
            [[
                'text' => 'Flow\\ETL\\DSL\\to_memory()',
                'url' => '/documentation/api/namespace/flow.etl.dsl/#function_to_memory',
                'fqn' => null,
                'code' => true,
            ]],
            self::textSegments('{@see \\Flow\\ETL\\DSL\\to_memory()}'),
        );
    }

    public function test_see_tag_naming_a_type_or_a_method_links(): void
    {
        static::assertSame(
            [
                [
                    'text' => 'Loader',
                    'url' => '/documentation/api/type/flow.etl.io.loader/',
                    'fqn' => 'Flow\\ETL\\IO\\Loader',
                    'code' => true,
                ],
                ['text' => ' and ', 'url' => null, 'fqn' => null],
                [
                    'text' => 'MemoryLoader::create()',
                    'url' => '/documentation/api/type/flow.etl.io.memoryloader/#method_create',
                    'fqn' => 'Flow\\ETL\\IO\\MemoryLoader',
                    'code' => true,
                ],
            ],
            self::textSegments('{@see Loader} and {@see MemoryLoader::create()}'),
        );
    }

    public function test_backtick_code_that_is_no_type_stays_code(): void
    {
        static::assertSame(
            [['text' => '$rows->count()', 'url' => null, 'fqn' => null, 'code' => true]],
            self::textSegments('`$rows->count()`'),
        );
    }

    public function test_name_that_does_not_resolve_stays_plain(): void
    {
        static::assertSame([['text' => 'Missing', 'url' => null, 'fqn' => null]], self::textSegments('`Missing`'));
    }

    public function test_param_with_a_spaced_generic_type_splits_into_type_and_description(): void
    {
        $tag = ApiReferenceMother::reverse()->linkedDocSections(
            [
                'description' => [],
                'blocks' => [],
                'tags' => [['name' => 'param', 'variable' => '$refs', 'text' => 'array<string, Loader> $refs text']],
                'aliases' => [],
            ],
            [],
            'Flow\\ETL\\IO',
            'flow-php/etl',
        )['tags'][0];

        static::assertSame('array<string, Loader>', implode('', array_column($tag['type_segments'] ?? [], 'text')));
        static::assertContains('/documentation/api/type/flow.etl.io.loader/', array_column(
            $tag['type_segments'] ?? [],
            'url',
        ));
        static::assertSame('$refs text', implode('', array_column($tag['text_segments'] ?? [], 'text')));
    }

    public function test_list_block_gives_one_segment_list_per_line_and_pre_block_gives_none(): void
    {
        $blocks = ApiReferenceMother::reverse()->linkedDocSections(
            [
                'description' => [],
                'blocks' => [['kind' => 'list', 'text' => "first\nsecond"], ['kind' => 'pre', 'text' => '| 1|']],
                'tags' => [],
                'aliases' => [],
            ],
            [],
            'Flow\\ETL\\IO',
            'flow-php/etl',
        )['blocks'];

        static::assertSame(
            [[['text' => 'first', 'url' => null, 'fqn' => null]], [['text' => 'second', 'url' => null, 'fqn' => null]]],
            $blocks[0]['segments'],
        );
        static::assertSame([], $blocks[1]['segments']);
    }

    public function test_tag_other_than_param_return_or_throws_stays_unchanged(): void
    {
        $tag = ['name' => 'see', 'variable' => '', 'text' => 'Loader'];

        static::assertSame(
            [$tag],
            ApiReferenceMother::reverse()->linkedDocSections(
                ['description' => [], 'blocks' => [], 'tags' => [$tag], 'aliases' => []],
                [],
                'Flow\\ETL\\IO',
                'flow-php/etl',
            )['tags'],
        );
    }

    /**
     * @return list<mixed>
     */
    public static function textSegments(string $text): array
    {
        return ApiReferenceMother::reverse()->linkedDocSections(
            ['description' => [], 'blocks' => [['kind' => 'text', 'text' => $text]], 'tags' => [], 'aliases' => []],
            [],
            'Flow\\ETL\\IO',
            'flow-php/etl',
        )['blocks'][0]['segments'];
    }
}
