<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\SchemaMismatchException;
use Flow\ETL\Functions\ArraySort\Sort;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Schema\Definition;
use Flow\Types\Value\Json;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\config;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\structure_schema;
use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function json_decode;
use function ksort;
use function range;

use const SORT_STRING;

final class ArraySortTest extends FlowTestCase
{
    public function test_array_sort_in_strict_mode(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "string".');

        new FunctionContext(flow_context(config()))->eval(
            ref('array')->arraySort(),
            ['array' => 'string'],
            schema(str_schema('array')),
        );
    }

    public static function one_document_in_two_orders(): Generator
    {
        yield 'as stored' => [<<<'JSON'
            [
              {
                "asin": "B00PHQB8EE",
                "images": [
                  {
                    "images": [
                      {
                        "link": "https://m.media-amazon.com/images/I/419NipwmTaL.jpg",
                        "width": 190,
                        "height": 500,
                        "variant": "MAIN"
                      },
                      {
                        "link": "https://m.media-amazon.com/images/I/419NipwmTaL._SL75_.jpg",
                        "width": 29,
                        "height": 75,
                        "variant": "MAIN"
                      },
                      {
                        "link": "https://m.media-amazon.com/images/I/61AQupUe5pL.jpg",
                        "width": 418,
                        "height": 1100,
                        "variant": "MAIN"
                      },
                      {
                        "link": "https://m.media-amazon.com/images/I/51XvsWDOBuS.jpg",
                        "width": 500,
                        "height": 279,
                        "variant": "PT01"
                      },
                      {
                        "link": "https://m.media-amazon.com/images/I/51XvsWDOBuS._SL75_.jpg",
                        "width": 75,
                        "height": 42,
                        "variant": "PT01"
                      }
                    ],
                    "marketplaceId": "ATVPDKIKX0DER"
                  }
                ],
                "synchronized_at": "2023-04-21 11:33:25"
              }
            ]
            JSON];
        yield 'reordered' => [<<<'JSON'
            [
              {
                "asin": "B00PHQB8EE",
                "images": [
                  {
                    "images": [
                    {
                        "link": "https://m.media-amazon.com/images/I/51XvsWDOBuS._SL75_.jpg",
                        "width": 75,
                        "height": 42,
                        "variant": "PT01"
                      },
                      {
                        "link": "https://m.media-amazon.com/images/I/419NipwmTaL.jpg",
                        "width": 190,
                        "height": 500,
                        "variant": "MAIN"
                      },
                      {
                        "link": "https://m.media-amazon.com/images/I/61AQupUe5pL.jpg",
                        "width": 418,
                        "height": 1100,
                        "variant": "MAIN"
                      },
                      {
                        "link": "https://m.media-amazon.com/images/I/419NipwmTaL._SL75_.jpg",
                        "width": 29,
                        "height": 75,
                        "variant": "MAIN"
                      },
                      {
                        "link": "https://m.media-amazon.com/images/I/51XvsWDOBuS.jpg",
                        "width": 500,
                        "height": 279,
                        "variant": "PT01"
                      }
                    ],
                    "marketplaceId": "ATVPDKIKX0DER"
                  }
                ],
                "synchronized_at": "2023-04-21 11:33:25"
              }
            ]
            JSON];
    }

    #[DataProvider('one_document_in_two_orders')]
    public function test_sorting_big_arrays(string $json): void
    {
        static::assertSame(
            [[
                '2023-04-21 11:33:25',
                'B00PHQB8EE',
                [[
                    'ATVPDKIKX0DER',
                    [
                        [29,  75,   'MAIN', 'https://m.media-amazon.com/images/I/419NipwmTaL._SL75_.jpg'],
                        [42,  75,   'PT01', 'https://m.media-amazon.com/images/I/51XvsWDOBuS._SL75_.jpg'],
                        [190, 500,  'MAIN', 'https://m.media-amazon.com/images/I/419NipwmTaL.jpg'],
                        [279, 500,  'PT01', 'https://m.media-amazon.com/images/I/51XvsWDOBuS.jpg'],
                        [418, 1100, 'MAIN', 'https://m.media-amazon.com/images/I/61AQupUe5pL.jpg'],
                    ],
                ]],
            ]],
            type_instance_of(Json::class)
                ->assert(new FunctionContext(flow_context())->eval(
                    ref('array')->arraySort(),
                    ['array' => type_array()->assert(json_decode($json, true, 512, JSON_THROW_ON_ERROR))],
                    schema(json_schema('array')),
                ))
                ->toArray(),
        );
    }

    public function test_sorting_nested_array_using_asort_algo(): void
    {
        // a json operand gives a json column: the sorted array is read back from it
        static::assertSame(
            [
                'a' => [
                    'g' => 'h',
                    'b' => [
                        'c' => 'd',
                        'e' => 'f',
                    ],
                ],
            ],
            type_instance_of(Json::class)
                ->assert(new FunctionContext(flow_context())->eval(
                    ref('array')->arraySort(Sort::asort),
                    [
                        'array' => [
                            'a' => [
                                'b' => [
                                    'e' => 'f',
                                    'c' => 'd',
                                ],
                                'g' => 'h',
                            ],
                        ],
                    ],
                    schema(json_schema('array')),
                ))
                ->toArray(),
        );
    }

    public function test_sorting_nested_associative_array(): void
    {
        // a json operand gives a json column: the sorted array is read back from it
        static::assertSame(
            [
                'a' => [
                    'b' => [
                        'c' => 'd',
                        'e' => 'f',
                    ],
                    'g' => 'h',
                ],
            ],
            type_instance_of(Json::class)
                ->assert(new FunctionContext(flow_context())->eval(
                    ref('array')->arraySort(Sort::ksort),
                    [
                        'array' => [
                            'a' => [
                                'g' => 'h',
                                'b' => [
                                    'e' => 'f',
                                    'c' => 'd',
                                ],
                            ],
                        ],
                    ],
                    schema(json_schema('array')),
                ))
                ->toArray(),
        );
    }

    public function test_sorting_non_array_value(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "string".');

        new FunctionContext(flow_context())->eval(
            ref('array')->arraySort(),
            ['array' => 'string'],
            schema(str_schema('array')),
        );
    }

    public function test_sorting_null_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ArraySort function requires non-null array');

        new FunctionContext(flow_context())->eval(
            ref('array')->arraySort(),
            ['array' => null],
            schema(map_schema('array', type_map(type_string(), type_integer()), nullable: true)),
        );
    }

    public function test_a_null_recursive_flag_leaves_nested_arrays_unsorted(): void
    {
        static::assertSame(
            ['a' => ['d' => 1, 'c' => 2], 'b' => ['z' => 1, 'y' => 2]],
            new FunctionContext(flow_context())->eval(
                ref('array')->arraySort(Sort::ksort, recursive: ref('recursive')),
                ['array' => ['b' => ['z' => 1, 'y' => 2], 'a' => ['d' => 1, 'c' => 2]], 'recursive' => null],
                schema(
                    map_schema('array', type_map(type_string(), type_map(type_string(), type_integer()))),
                    bool_schema('recursive', nullable: true),
                ),
            ),
        );
    }

    public function test_ksort_declares_key_sorted_structure_fields(): void
    {
        static::assertSame(
            'structure{a: integer, b: integer}',
            new ReferenceResolver()
                ->resolve(
                    ref('structure')->arraySort(Sort::ksort),
                    schema(structure_schema('structure', type_structure([
                        'b' => type_integer(),
                        'a' => type_integer(),
                    ]))),
                )
                ->returns()
                ->toString(),
        );
    }

    public function test_a_value_sort_keeps_the_declared_field_order(): void
    {
        static::assertSame(
            'structure{b: integer, a: integer}',
            new ReferenceResolver()
                ->resolve(
                    ref('structure')->arraySort(Sort::asort),
                    schema(structure_schema('structure', type_structure([
                        'b' => type_integer(),
                        'a' => type_integer(),
                    ]))),
                )
                ->returns()
                ->toString(),
        );
    }

    public function test_krsort_declares_reverse_key_sorted_structure_fields(): void
    {
        static::assertSame(
            'structure{b: integer, a: integer}',
            new ReferenceResolver()
                ->resolve(
                    ref('structure')->arraySort(Sort::krsort),
                    schema(structure_schema('structure', type_structure([
                        'a' => type_integer(),
                        'b' => type_integer(),
                    ]))),
                )
                ->returns()
                ->toString(),
        );
    }

    public function test_ksort_orders_across_the_required_and_optional_buckets(): void
    {
        static::assertSame(
            'structure{a?: integer, z: integer}',
            new ReferenceResolver()
                ->resolve(
                    ref('structure')->arraySort(Sort::ksort),
                    schema(structure_schema('structure', type_structure([
                        'z' => type_integer(),
                        'a' => structure_element('a', type_integer(), optional: true),
                    ]))),
                )
                ->returns()
                ->toString(),
        );
    }

    public function test_ksort_reproduces_php_key_order_for_numeric_element_names(): void
    {
        static::assertSame(
            'structure{9: integer, 10: integer, b: integer}',
            new ReferenceResolver()
                ->resolve(
                    ref('structure')->arraySort(Sort::ksort),
                    schema(structure_schema('structure', type_structure([
                        10 => type_integer(),
                        9 => type_integer(),
                        'b' => type_integer(),
                    ]))),
                )
                ->returns()
                ->toString(),
        );
    }

    /**
     * @param array<array-key, string> $map
     * @param array<array-key, string> $expected
     */
    #[TestWith([Sort::sort, [7 => 'x', 1 => 'z', 3 => 'y'], [7 => 'x', 3 => 'y', 1 => 'z'], false])]
    #[TestWith([Sort::rsort, [7 => 'x', 1 => 'z', 3 => 'y'], [1 => 'z', 3 => 'y', 7 => 'x'], false])]
    #[TestWith([Sort::asort, [7 => 'x', 1 => 'z', 3 => 'y'], [7 => 'x', 3 => 'y', 1 => 'z'], false])]
    #[TestWith([Sort::ksort, [7 => 'x', 1 => 'z', 3 => 'y'], [1 => 'z', 3 => 'y', 7 => 'x'], false])]
    #[TestWith([Sort::sort, [1 => 'y', 'b' => 'x'], ['b' => 'x', 1 => 'y'], true])]
    #[TestWith([Sort::rsort, [1 => 'x', 'b' => 'y'], ['b' => 'y', 1 => 'x'], true])]
    #[TestWith([Sort::asort, [1 => 'y', 'b' => 'x'], ['b' => 'x', 1 => 'y'], true])]
    #[TestWith([Sort::ksort, ['b' => 'x', 'a' => 'y'], ['a' => 'y', 'b' => 'x'], true])]
    public function test_a_sorted_map_keeps_its_keys(Sort $sort, array $map, array $expected, bool $textKeys): void
    {
        $type = type_map($textKeys ? type_string() : type_integer(), type_string());
        $schema = schema(map_schema('map', $type));

        static::assertEquals(
            $type,
            new ReferenceResolver()
                ->resolve(ref('map')->arraySort($sort), $schema)
                ->returns(),
        );
        static::assertSame($expected, new FunctionContext(flow_context())->eval(
            ref('map')->arraySort($sort),
            ['map' => $map],
            $schema,
        ));
    }

    /**
     * @param array<array-key, string> $map
     */
    #[TestWith([[1 => 'y', 3 => 'z', 7 => 'x'], false])]
    #[TestWith([[1 => 'x', 'b' => 'y'], true])]
    public function test_a_shuffled_map_keeps_the_value_of_every_key(array $map, bool $textKeys): void
    {
        $shuffled = type_array()->assert(new FunctionContext(flow_context())->eval(
            ref('map')->arraySort(Sort::shuffle),
            ['map' => $map],
            schema(map_schema('map', type_map($textKeys ? type_string() : type_integer(), type_string()))),
        ));
        ksort($shuffled);
        ksort($map);

        static::assertSame($map, $shuffled);
    }

    public function test_shuffle_changes_the_order_of_a_map(): void
    {
        $map = range(1, 100);
        unset($map[0]);

        static::assertNotSame($map, new FunctionContext(flow_context())->eval(
            ref('map')->arraySort(Sort::shuffle),
            ['map' => $map],
            schema(map_schema('map', type_map(type_integer(), type_integer()))),
        ));
    }

    /**
     * @param Definition<mixed> $definition
     * @param array<array-key, int> $value
     */
    #[DataProvider('shuffled_operands')]
    public function test_shuffle_takes_no_flags(Definition $definition, array $value): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ArraySort function with Sort::shuffle takes no flags');

        new FunctionContext(flow_context())->eval(
            ref('value')->arraySort(Sort::shuffle, SORT_STRING),
            ['value' => $value],
            schema($definition),
        );
    }

    /**
     * @return Generator<string, array{Definition<mixed>, array<array-key, int>}>
     */
    public static function shuffled_operands(): Generator
    {
        yield 'a list' => [list_schema('value', type_list(type_integer())), [1, 2]];
        yield 'a map' => [map_schema('value', type_map(type_integer(), type_integer())), [7 => 1, 3 => 2]];
    }

    #[TestWith([Sort::sort])]
    #[TestWith([Sort::rsort])]
    #[TestWith([Sort::shuffle])]
    public function test_a_sort_that_renumbers_a_structure_is_refused(Sort $sort): void
    {
        $this->expectException(SchemaMismatchException::class);
        $this->expectExceptionMessageIsOrContains('to structure{m: map<integer, string>}');

        new FunctionContext(flow_context())->eval(
            ref('structure')->arraySort($sort),
            ['structure' => ['m' => [7 => 'b', 3 => 'a']]],
            schema(structure_schema('structure', type_structure(['m' => type_map(type_integer(), type_string())]))),
        );
    }

    public function test_the_flags_reach_the_sort_of_a_map(): void
    {
        static::assertSame(
            [1 => '10', 7 => '9'],
            new FunctionContext(flow_context())->eval(
                ref('map')->arraySort(Sort::sort, SORT_STRING),
                ['map' => [7 => '9', 1 => '10']],
                schema(map_schema('map', type_map(type_integer(), type_string()))),
            ),
        );
    }

    public function test_a_map_nested_in_a_list_keeps_its_keys(): void
    {
        static::assertSame(
            [[3 => 'a', 7 => 'b']],
            new FunctionContext(flow_context())->eval(
                ref('list')->arraySort(),
                ['list' => [[7 => 'b', 3 => 'a']]],
                schema(list_schema('list', type_list(type_map(type_integer(), type_string())))),
            ),
        );
    }

    public function test_a_map_nested_in_a_map_keeps_its_keys(): void
    {
        static::assertSame(
            [5 => [3 => 'a', 7 => 'b']],
            new FunctionContext(flow_context())->eval(
                ref('map')->arraySort(),
                ['map' => [5 => [7 => 'b', 3 => 'a']]],
                schema(map_schema('map', type_map(type_integer(), type_map(type_integer(), type_string())))),
            ),
        );
    }

    public function test_a_list_nested_in_a_map_is_sorted_as_a_list(): void
    {
        static::assertSame(
            [7 => ['a', 'b']],
            new FunctionContext(flow_context())->eval(
                ref('map')->arraySort(),
                ['map' => [7 => ['b', 'a']]],
                schema(map_schema('map', type_map(type_integer(), type_list(type_string())))),
            ),
        );
    }

    public function test_a_map_nested_in_a_structure_keeps_its_keys(): void
    {
        static::assertSame(
            ['m' => [3 => 'a', 7 => 'b']],
            new FunctionContext(flow_context())->eval(
                ref('structure')->arraySort(Sort::asort),
                ['structure' => ['m' => [7 => 'b', 3 => 'a']]],
                schema(structure_schema('structure', type_structure([
                    'm' => type_map(type_integer(), type_string()),
                ]))),
            ),
        );
    }

    public function test_a_list_is_sorted_with_new_positions(): void
    {
        static::assertSame(
            [1, 2, 3],
            new FunctionContext(flow_context())->eval(
                ref('list')->arraySort(),
                ['list' => [3, 1, 2]],
                schema(list_schema('list', type_list(type_integer()))),
            ),
        );
    }
}
