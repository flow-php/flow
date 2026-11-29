<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Functions\ListSelect;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Functions\ScalarFunction;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\Context\ScalarFunctionFixtures;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\PhpBackend;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final class ListSelectTest extends FlowTestCase
{
    public function test_selecting_from_a_list_of_maps_declares_optional_map_value_types(): void
    {
        /** @var ScalarFunction $resolved */
        $resolved = (new ReferenceResolver())->resolve(
            new ListSelect(ref('list'), 'field'),
            schema(list_schema('list', type_list(type_map(type_string(), type_integer())))),
        );

        static::assertSame('?list<structure{field: ?integer}>', $resolved->returns()->toString());
    }

    public function test_selecting_from_a_list_of_maps_of_mixed_keeps_the_value_mixed(): void
    {
        /** @var ScalarFunction $resolved */
        $resolved = (new ReferenceResolver())->resolve(
            new ListSelect(ref('list'), 'field'),
            schema(list_schema('list', type_list(type_map(type_string(), type_mixed())))),
        );

        static::assertSame('?list<structure{field: mixed}>', $resolved->returns()->toString());
    }

    public function test_selecting_from_a_list_of_scalars_declares_null_element_types(): void
    {
        /** @var ScalarFunction $resolved */
        $resolved = (new ReferenceResolver())->resolve(
            new ListSelect(ref('list'), 'field'),
            schema(list_schema('list', type_list(type_string()))),
        );

        static::assertSame('?list<structure{field: null}>', $resolved->returns()->toString());
    }

    public function test_selecting_non_existing_value_from_list_using_alias(): void
    {
        static::assertEquals(
            [
                ['id' => 1, 'mail' => null],
                ['id' => 2, 'mail' => null],
                ['id' => 3, 'mail' => null],
            ],
            (new FunctionContext(flow_context()))->eval(
                new ListSelect(ref('list'), ref('id'), ref('mail')),
                [
                    'list' => [
                        ['id' => 1, 'name' => 'test'],
                        ['id' => 2, 'name' => 'test2'],
                        ['id' => 3, 'name' => 'test3'],
                    ],
                ],
                schema(list_schema(
                    'list',
                    type_list(type_structure(['id' => type_integer(), 'name' => type_string()])),
                )),
            ),
        );
    }

    public function test_selecting_value_from_list(): void
    {
        static::assertEquals(
            [
                ['id' => 1],
                ['id' => 2],
                ['id' => 3],
            ],
            (new FunctionContext(flow_context()))->eval(
                new ListSelect(ref('list'), 'id'),
                [
                    'list' => [
                        ['id' => 1, 'name' => 'test'],
                        ['id' => 2, 'name' => 'test2'],
                        ['id' => 3, 'name' => 'test3'],
                    ],
                ],
                schema(list_schema(
                    'list',
                    type_list(type_structure(['id' => type_integer(), 'name' => type_string()])),
                )),
            ),
        );
    }

    public function test_a_null_list_does_not_stop_the_next_row(): void
    {
        static::assertEquals(
            [null, [['id' => 1]]],
            (new FunctionContext(flow_context()))
                ->column(
                    new ListSelect(ref('list'), 'id'),
                    [['list' => null], ['list' => [['id' => 1, 'name' => 'test']]]],
                    schema(list_schema(
                        'list',
                        type_list(type_structure(['id' => type_integer(), 'name' => type_string()])),
                        nullable: true,
                    )),
                )
                ->values(),
        );
    }

    public function test_selecting_value_from_list_using_alias(): void
    {
        static::assertEquals(
            [
                ['new_id' => 1],
                ['new_id' => 2],
                ['new_id' => 3],
            ],
            (new FunctionContext(flow_context()))->eval(
                new ListSelect(ref('list'), ref('id')->as('new_id')),
                [
                    'list' => [
                        ['id' => 1, 'name' => 'test'],
                        ['id' => 2, 'name' => 'test2'],
                        ['id' => 3, 'name' => 'test3'],
                    ],
                ],
                schema(list_schema(
                    'list',
                    type_list(type_structure(['id' => type_integer(), 'name' => type_string()])),
                )),
            ),
        );
    }

    public function test_selecting_value_from_simple_list(): void
    {
        static::assertEquals(
            [
                ['id' => null],
                ['id' => null],
                ['id' => null],
                ['id' => null],
            ],
            (new FunctionContext(flow_context()))->eval(
                new ListSelect(ref('list'), ref('id')),
                ['list' => [
                    'a',
                    'b',
                    'c',
                    'd',
                ]],
                schema(list_schema('list', type_list(type_string()))),
            ),
        );
    }

    public function test_describe_round_trips(): void
    {
        $context = new FunctionContext();
        $function = new ListSelect(ref('list_of_structs'), 'field');
        $rebuilt = DescribeRoundTrip::rebuilt($function);
        $rows = ScalarFunctionFixtures::rows(new PhpBackend());
        $schema = ScalarFunctionFixtures::schema();

        static::assertSame($context->exported($function, $rows, $schema), $context->exported($rebuilt, $rows, $schema));
    }
}
