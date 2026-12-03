<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Kernels\HashJoin;

use DateTimeImmutable;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\SchemaDefinitionNotUniqueException;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Functions\Join\Condition\All;
use Flow\ETL\Functions\Join\Condition\Any;
use Flow\ETL\Functions\Join\Condition\Equal;
use Flow\ETL\Functions\Join\Condition\Identical;
use Flow\ETL\Functions\Join\Expression;
use Flow\ETL\Kernels\HashJoin\Joiner;
use Flow\ETL\Kernels\HashJoin\JoinSide;
use Flow\ETL\Tests\Context\BackendsContext;
use Flow\ETL\Tests\Double\ProgressSpy;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\JoinerMother;
use Flow\ETL\Values\BatchSize;
use Flow\ETL\Values\Column\AdaptiveBackend;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Join\JoinType;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\join_on;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_list;
use function iterator_to_array;
use function range;

final class JoinerTest extends FlowTestCase
{
    /**
     * @return Generator<string, list<mixed>>
     */
    public static function key_matching_cases(): Generator
    {
        $nullableLeft = schema(int_schema('id', nullable: true), str_schema('l'));
        $nullableRight = schema(int_schema('uid', nullable: true), str_schema('r'));
        $nullLeft = [['id' => 1, 'l' => 'a'], ['id' => null, 'l' => 'b'], ['id' => 2, 'l' => 'c']];
        $nullRight = [['uid' => null, 'r' => 'x'], ['uid' => 1, 'r' => 'y'], ['uid' => 2, 'r' => 'z']];
        $ay = ['id' => 1, 'l' => 'a', 'uid' => 1, 'r' => 'y'];
        $cz = ['id' => 2, 'l' => 'c', 'uid' => 2, 'r' => 'z'];
        $bPadded = ['id' => null, 'l' => 'b', 'uid' => null, 'r' => null];
        $xPadded = ['id' => null, 'l' => null, 'uid' => null, 'r' => 'x'];
        $equal = Expression::on(new Equal('id', 'uid'));
        $cases = [];

        foreach ([false => 'probe left', true => 'probe right'] as $buildLeft => $label) {
            $cases["null keys on each side, equal, inner join, {$label}"] = [
                $equal,
                JoinType::inner,
                $nullLeft,
                $nullableLeft,
                $nullRight,
                $nullableRight,
                (bool) $buildLeft,
                [$ay, $cz],
            ];
            $cases["null keys on each side, equal, left join, {$label}"] = [
                $equal,
                JoinType::left,
                $nullLeft,
                $nullableLeft,
                $nullRight,
                $nullableRight,
                (bool) $buildLeft,
                $buildLeft ? [$ay, $cz, $bPadded] : [$ay, $bPadded, $cz],
            ];
            $cases["null keys on each side, equal, right join, {$label}"] = [
                $equal,
                JoinType::right,
                $nullLeft,
                $nullableLeft,
                $nullRight,
                $nullableRight,
                (bool) $buildLeft,
                $buildLeft ? [$xPadded, $ay, $cz] : [$ay, $cz, $xPadded],
            ];
            $cases["identical never matches null to null, {$label}"] = [
                Expression::on(new Identical('id', 'uid')),
                JoinType::inner,
                $nullLeft,
                $nullableLeft,
                $nullRight,
                $nullableRight,
                (bool) $buildLeft,
                [$ay, $cz],
            ];
            $cases["integer keys against float keys, {$label}"] = [
                $equal,
                JoinType::inner,
                [['id' => 1], ['id' => 2], ['id' => 3]],
                schema(int_schema('id')),
                [['uid' => 1.0, 'r' => 'one'], ['uid' => 2.5, 'r' => 'two and a half'], ['uid' => 3.0, 'r' => 'three']],
                schema(float_schema('uid'), str_schema('r')),
                (bool) $buildLeft,
                [['id' => 1, 'uid' => 1.0, 'r' => 'one'], ['id' => 3, 'uid' => 3.0, 'r' => 'three']],
            ];
            $cases["a string key against an integer key, {$label}"] = [
                Expression::on(new Equal('code', 'uid')),
                JoinType::inner,
                [['code' => '1'], ['code' => '01'], ['code' => '2']],
                schema(str_schema('code')),
                [['uid' => 1, 'r' => 'one'], ['uid' => 2, 'r' => 'two']],
                schema(int_schema('uid'), str_schema('r')),
                (bool) $buildLeft,
                [
                    ['code' => '1', 'uid' => 1, 'r' => 'one'],
                    ['code' => '01', 'uid' => 1, 'r' => 'one'],
                    ['code' => '2', 'uid' => 2, 'r' => 'two'],
                ],
            ];
            $cases["a composite key, {$label}"] = [
                Expression::on(new All(new Equal('a', 'x'), new Equal('b', 'y'))),
                JoinType::inner,
                [['a' => 1, 'b' => 'p'], ['a' => 1, 'b' => 'q'], ['a' => 2, 'b' => 'p']],
                schema(int_schema('a'), str_schema('b')),
                [
                    ['x' => 1, 'y' => 'q', 'r' => 'r1'],
                    ['x' => 2, 'y' => 'p', 'r' => 'r2'],
                    ['x' => 1, 'y' => 'p', 'r' => 'r3'],
                ],
                schema(int_schema('x'), str_schema('y'), str_schema('r')),
                (bool) $buildLeft,
                $buildLeft
                    ? [
                        ['a' => 1, 'b' => 'q', 'x' => 1, 'y' => 'q', 'r' => 'r1'],
                        ['a' => 2, 'b' => 'p', 'x' => 2, 'y' => 'p', 'r' => 'r2'],
                        ['a' => 1, 'b' => 'p', 'x' => 1, 'y' => 'p', 'r' => 'r3'],
                    ]
                    : [
                        ['a' => 1, 'b' => 'p', 'x' => 1, 'y' => 'p', 'r' => 'r3'],
                        ['a' => 1, 'b' => 'q', 'x' => 1, 'y' => 'q', 'r' => 'r1'],
                        ['a' => 2, 'b' => 'p', 'x' => 2, 'y' => 'p', 'r' => 'r2'],
                    ],
            ];
            $cases["equal mixed with identical, {$label}"] = [
                Expression::on(new All(new Equal('id', 'uid'), new Identical('kind', 'rkind'))),
                JoinType::inner,
                [['id' => 1, 'kind' => null], ['id' => 1, 'kind' => 'a'], ['id' => 2, 'kind' => 'b']],
                schema(int_schema('id'), str_schema('kind', nullable: true)),
                [
                    ['uid' => 1, 'rkind' => null, 'r' => 'n'],
                    ['uid' => 1, 'rkind' => 'a', 'r' => 'm'],
                    ['uid' => 2, 'rkind' => 'c', 'r' => 'o'],
                ],
                schema(int_schema('uid'), str_schema('rkind', nullable: true), str_schema('r')),
                (bool) $buildLeft,
                [['id' => 1, 'kind' => 'a', 'uid' => 1, 'rkind' => 'a', 'r' => 'm']],
            ];
            $cases["a list of datetimes key meets equal as the condition compares it, {$label}"] = [
                Expression::on(new Equal('days', 'rdays')),
                JoinType::inner,
                [
                    ['id' => 1, 'days' => [new DateTimeImmutable('2024-01-01 00:00:00 UTC')]],
                    ['id' => 2, 'days' => [new DateTimeImmutable('2024-01-02 00:00:00 UTC')]],
                ],
                schema(int_schema('id'), list_schema('days', type_list(type_datetime()))),
                [['rdays' => [new DateTimeImmutable('2024-01-01 00:00:00 UTC')], 'r' => 'a']],
                schema(list_schema('rdays', type_list(type_datetime())), str_schema('r')),
                (bool) $buildLeft,
                [],
            ];
        }

        yield from BackendsContext::perBackend($cases);
    }

    public function test_any_comparison_falls_back_to_verifying_every_pair(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        $joiner = JoinerMother::of(
            Expression::on(new Any(new Equal('id', 'user_id'), new Equal('email', 'contact'))),
            JoinType::inner,
            new AdaptiveBackend(),
        );

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'email' => 'alice@flow.php'], ['id' => 2, 'email' => 'bob@flow.php']],
                schema(int_schema('id'), str_schema('email')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [
                    ['user_id' => 5, 'contact' => 'alice@flow.php', 'name' => 'Alice'],
                    ['user_id' => 2, 'contact' => 'other@flow.php', 'name' => 'Bob'],
                ],
                schema(int_schema('user_id'), str_schema('contact'), str_schema('name')),
            ))),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame(
            [
                [
                    'id' => 1,
                    'email' => 'alice@flow.php',
                    'user_id' => 5,
                    'contact' => 'alice@flow.php',
                    'name' => 'Alice',
                ],
                ['id' => 2, 'email' => 'bob@flow.php', 'user_id' => 2, 'contact' => 'other@flow.php', 'name' => 'Bob'],
            ],
            $joined,
        );
    }

    public function test_all_with_any_hashes_by_the_equality_and_verifies_the_rest(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        $joiner = JoinerMother::of(
            Expression::on(
                new All(
                    new Equal('id', 'user_id'),
                    new Any(new Equal('email', 'contact'), new Equal('phone', 'phone')),
                ),
            ),
            JoinType::inner,
            new AdaptiveBackend(),
        );

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [
                    ['id' => 1, 'email' => 'alice@flow.php', 'phone' => '111'],
                    ['id' => 2, 'email' => 'bob@flow.php', 'phone' => '222'],
                ],
                schema(int_schema('id'), str_schema('email'), str_schema('phone')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [
                    ['user_id' => 1, 'contact' => 'alice@flow.php', 'phone' => '999'],
                    ['user_id' => 2, 'contact' => 'other@flow.php', 'phone' => '999'],
                ],
                schema(int_schema('user_id'), str_schema('contact'), str_schema('phone')),
            ))),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        // id=1 matches via email, id=2 has an id match but fails the Any residual
        static::assertSame(
            [
                [
                    'id' => 1,
                    'email' => 'alice@flow.php',
                    'phone' => '111',
                    'user_id' => 1,
                    'contact' => 'alice@flow.php',
                ],
            ],
            $joined,
        );
    }

    public function test_unmatched_build_rows_are_flushed_in_batches_of_a_thousand_by_default(): void
    {
        $expression = join_on(['id' => 'user_id']);
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        static::assertSame(
            [1000, 1],
            array_map(
                static fn(Rows $batch): int => $batch->count(),
                iterator_to_array(
                    new Joiner(
                        JoinType::right,
                        $expression->schema(JoinType::right),
                        $expression->keys(),
                        $expression,
                        new AdaptiveBackend(),
                    )->join(
                        JoinSide::of($batches(array_to_rows([['id' => 0]], schema(int_schema('id'))))),
                        JoinSide::of($batches(array_to_rows(
                            array_map(static fn(int $id): array => ['user_id' => $id], range(1, 1001)),
                            schema(int_schema('user_id')),
                        ))),
                    ),
                    false,
                ),
            ),
        );
    }

    public function test_counts_every_probe_row_once_and_is_busy_for_the_build_and_the_hash_table(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };
        $progress = new ProgressSpy();

        iterator_to_array(
            JoinerMother::of(
                join_on(['id' => 'user_id']),
                JoinType::inner,
                progress: $progress->stage(StageName::join),
            )->join(
                JoinSide::of($batches(array_to_rows(
                    array_map(static fn(int $id): array => ['id' => $id], range(1, 10)),
                    schema(int_schema('id')),
                ))),
                JoinSide::of($batches(array_to_rows(
                    array_map(static fn(int $id): array => ['user_id' => $id], range(1, 2500)),
                    schema(int_schema('user_id')),
                ))),
            ),
            false,
        );

        static::assertSame(
            [['join', 'busy'], ['join', 'busy'], ['join', 'busy'], ['join', 'busy'], ['join', 10]],
            $progress->advancedCalls(),
        );
    }

    public function test_duplicated_right_rows_are_all_joined(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::inner, new AdaptiveBackend());

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows([['id' => 1]], schema(int_schema('id'))))),
            JoinSide::of($batches(array_to_rows(
                [['user_id' => 1, 'name' => 'Alice'], ['user_id' => 1, 'name' => 'Alice']],
                schema(int_schema('user_id'), str_schema('name')),
            ))),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertCount(2, $joined);
    }

    public function test_inner_join_emits_every_matching_right_row(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::inner, new AdaptiveBackend());

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'amount' => 100]],
                schema(int_schema('id'), int_schema('amount')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [
                    ['user_id' => 1, 'role' => 'admin'],
                    ['user_id' => 1, 'role' => 'writer'],
                    ['user_id' => 2, 'role' => 'reader'],
                ],
                schema(int_schema('user_id'), str_schema('role')),
            ))),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame(
            [
                ['id' => 1, 'amount' => 100, 'user_id' => 1, 'role' => 'admin'],
                ['id' => 1, 'amount' => 100, 'user_id' => 1, 'role' => 'writer'],
            ],
            $joined,
        );
    }

    public function test_inner_join_drops_duplicated_right_join_columns(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        $joiner = JoinerMother::of(join_on(['id' => 'id']), JoinType::inner, new AdaptiveBackend());

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'amount' => 100]],
                schema(int_schema('id'), int_schema('amount')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'name' => 'Alice']],
                schema(int_schema('id'), str_schema('name')),
            ))),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame([['id' => 1, 'amount' => 100, 'name' => 'Alice']], $joined);
    }

    public function test_left_anti_join_keeps_left_row_on_hash_hit_without_match(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        // int 1 and string "1" hash into the same bucket but are not identical
        $joiner = JoinerMother::of(
            Expression::on(new Identical('id', 'user_id')),
            JoinType::left_anti,
            new AdaptiveBackend(),
        );

        $right = static function (): Generator {
            yield array_to_rows([['user_id' => '2']], schema(str_schema('user_id')));
            yield array_to_rows([['user_id' => '9']], schema(str_schema('user_id')));
        };

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows([['id' => '1'], ['id' => '2']], schema(str_schema('id'))))),
            JoinSide::of($right()),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        // '2' is identical to the right's '2' and drops out; '1' only collides by hash with int 1
        static::assertSame([['id' => '1']], $joined);
    }

    public function test_left_join_keeps_left_row_on_hash_hit_without_match(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        // int 1 and string "1" hash into the same bucket but are not identical
        $joiner = JoinerMother::of(
            Expression::on(new Identical('id', 'user_id')),
            JoinType::left,
            new AdaptiveBackend(),
        );

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'amount' => 100]],
                schema(int_schema('id'), int_schema('amount')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [['user_id' => '1', 'name' => 'Alice']],
                schema(str_schema('user_id'), str_schema('name')),
            ))),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame([['id' => 1, 'amount' => 100, 'user_id' => null, 'name' => null]], $joined);
    }

    public function test_left_join_pads_unmatched_left_rows_with_nulls(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::left, new AdaptiveBackend());

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'amount' => 100], ['id' => 404, 'amount' => 200]],
                schema(int_schema('id'), int_schema('amount')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [['user_id' => 1, 'name' => 'Alice']],
                schema(int_schema('user_id'), str_schema('name')),
            ))),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame(
            [
                ['id' => 1, 'amount' => 100, 'user_id' => 1, 'name' => 'Alice'],
                ['id' => 404, 'amount' => 200, 'user_id' => null, 'name' => null],
            ],
            $joined,
        );
    }

    public function test_prefix_collision_with_left_column_throws(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $this->expectException(SchemaDefinitionNotUniqueException::class);
        $this->expectExceptionMessageIsOrContains('Column definitions must be unique, duplicated columns: [left_name]');

        $joiner = JoinerMother::of(
            join_on(['id' => 'user_id'], join_prefix: 'left_'),
            JoinType::inner,
            new AdaptiveBackend(),
        );

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'left_name' => 'collision']],
                schema(int_schema('id'), str_schema('left_name')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [['user_id' => 1, 'name' => 'Alice']],
                schema(int_schema('user_id'), str_schema('name')),
            ))),
        ) as $batch) {
            $batch->count();
        }
    }

    public function test_swapped_inner_join_emits_the_same_rows(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::inner, new AdaptiveBackend());

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'amount' => 100]],
                schema(int_schema('id'), int_schema('amount')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [
                    ['user_id' => 1, 'role' => 'admin'],
                    ['user_id' => 1, 'role' => 'writer'],
                    ['user_id' => 2, 'role' => 'reader'],
                ],
                schema(int_schema('user_id'), str_schema('role')),
            ))),
            buildLeft: true,
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame(
            [
                ['id' => 1, 'amount' => 100, 'user_id' => 1, 'role' => 'admin'],
                ['id' => 1, 'amount' => 100, 'user_id' => 1, 'role' => 'writer'],
            ],
            $joined,
        );
    }

    public function test_swapped_left_anti_join_emits_unmatched_left_rows_at_the_end(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::left_anti, new AdaptiveBackend());

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))))),
            JoinSide::of($batches(array_to_rows([['user_id' => 1]], schema(int_schema('user_id'))))),
            buildLeft: true,
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame([['id' => 2]], $joined);
    }

    public function test_swapped_left_join_pads_unmatched_left_rows_at_the_end(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::left, new AdaptiveBackend());

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'amount' => 100], ['id' => 404, 'amount' => 200]],
                schema(int_schema('id'), int_schema('amount')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [['user_id' => 1, 'name' => 'Alice']],
                schema(int_schema('user_id'), str_schema('name')),
            ))),
            buildLeft: true,
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame(
            [
                ['id' => 1, 'amount' => 100, 'user_id' => 1, 'name' => 'Alice'],
                ['id' => 404, 'amount' => 200, 'user_id' => null, 'name' => null],
            ],
            $joined,
        );
    }

    public function test_swapped_left_join_with_empty_right_side_pads_every_left_row(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $empty = static function (): Generator {
            yield from [];
        };

        $joined = [];

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::left, new AdaptiveBackend());

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'amount' => 100]],
                schema(int_schema('id'), int_schema('amount')),
            ))),
            JoinSide::of($empty()),
            buildLeft: true,
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame([['id' => 1, 'amount' => 100]], $joined);
    }

    public function test_swapped_right_join_pads_unmatched_right_rows_inline(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::right, new AdaptiveBackend());

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'amount' => 100]],
                schema(int_schema('id'), int_schema('amount')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [['user_id' => 1, 'name' => 'Alice'], ['user_id' => 2, 'name' => 'Bob']],
                schema(int_schema('user_id'), str_schema('name')),
            ))),
            buildLeft: true,
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame(
            [
                ['id' => 1, 'amount' => 100, 'user_id' => 1, 'name' => 'Alice'],
                ['id' => null, 'amount' => null, 'user_id' => 2, 'name' => 'Bob'],
            ],
            $joined,
        );
    }

    public function test_right_join_emits_unmatched_right_rows_with_null_left_entries(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::right, new AdaptiveBackend());

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'amount' => 100]],
                schema(int_schema('id'), int_schema('amount')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [['user_id' => 1, 'name' => 'Alice'], ['user_id' => 2, 'name' => 'Bob']],
                schema(int_schema('user_id'), str_schema('name')),
            ))),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame(
            [
                ['id' => 1, 'amount' => 100, 'user_id' => 1, 'name' => 'Alice'],
                ['id' => null, 'amount' => null, 'user_id' => 2, 'name' => 'Bob'],
            ],
            $joined,
        );
    }

    public function test_left_join_emits_a_schema_declaring_the_right_side_nullable(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        static::assertEquals(
            schema(
                int_schema('id'),
                int_schema('amount'),
                int_schema('user_id', nullable: true),
                str_schema('name', nullable: true),
            ),
            iterator_to_array(
                JoinerMother::of(join_on(['id' => 'user_id']), JoinType::left, new AdaptiveBackend())->join(
                    JoinSide::of($batches(array_to_rows(
                        [['id' => 1, 'amount' => 100], ['id' => 404, 'amount' => 200]],
                        schema(int_schema('id'), int_schema('amount')),
                    ))),
                    JoinSide::of($batches(array_to_rows(
                        [['user_id' => 1, 'name' => 'Alice']],
                        schema(int_schema('user_id'), str_schema('name')),
                    ))),
                ),
                preserve_keys: false,
            )[0]->schema(),
        );
    }

    public function test_right_join_emits_a_schema_declaring_the_left_side_nullable(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        static::assertEquals(
            schema(
                int_schema('id', nullable: true),
                int_schema('amount', nullable: true),
                int_schema('user_id'),
                str_schema('name'),
            ),
            iterator_to_array(
                JoinerMother::of(join_on(['id' => 'user_id']), JoinType::right, new AdaptiveBackend())->join(
                    JoinSide::of($batches(array_to_rows(
                        [['id' => 1, 'amount' => 100]],
                        schema(int_schema('id'), int_schema('amount')),
                    ))),
                    JoinSide::of($batches(array_to_rows(
                        [['user_id' => 1, 'name' => 'Alice'], ['user_id' => 404, 'name' => 'Bob']],
                        schema(int_schema('user_id'), str_schema('name')),
                    ))),
                ),
                preserve_keys: false,
            )[0]->schema(),
        );
    }

    public function test_every_batch_of_a_multi_batch_left_side_shares_one_output_schema(): void
    {
        $emitted = iterator_to_array(
            JoinerMother::of(join_on(['id' => 'user_id']), JoinType::left, new AdaptiveBackend())->join(
                JoinSide::of(
                    (static function (): Generator {
                        yield array_to_rows(
                            [['id' => 1, 'amount' => 100]],
                            schema(int_schema('id'), int_schema('amount')),
                        );
                        yield array_to_rows(
                            [['id' => 404, 'amount' => 200]],
                            schema(int_schema('id'), int_schema('amount')),
                        );
                    })(),
                ),
                JoinSide::of(
                    (static function (): Generator {
                        yield array_to_rows(
                            [['user_id' => 1, 'name' => 'Alice']],
                            schema(int_schema('user_id'), str_schema('name')),
                        );
                    })(),
                ),
            ),
            preserve_keys: false,
        );

        static::assertCount(2, $emitted);
        static::assertEquals($emitted[0]->schema(), $emitted[1]->schema());
    }

    public function test_a_padded_row_covers_a_right_column_no_source_row_carried(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::left, new AdaptiveBackend());

        $joined = [];

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows([['id' => 1], ['id' => 404]], schema(int_schema('id'))))),
            JoinSide::of($batches(array_to_rows(
                [['user_id' => 1, 'name' => 'Alice']],
                schema(int_schema('user_id'), str_schema('name'), str_schema('nickname', nullable: true)),
            ))),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame(
            [
                ['id' => 1, 'user_id' => 1, 'name' => 'Alice', 'nickname' => null],
                ['id' => 404, 'user_id' => null, 'name' => null, 'nickname' => null],
            ],
            $joined,
        );
    }

    /**
     * An unknown key matches nothing in SQL rather than aborting the join: the null keys into a bucket
     * and no comparison in it succeeds, so the row falls out unmatched.
     */
    public function test_a_row_omitting_a_nullable_join_key_is_unmatched_rather_than_refused(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::left, new AdaptiveBackend());

        $joined = [];

        foreach ($joiner->join(
            JoinSide::of($batches(array_to_rows(
                [['id' => 1, 'l' => 'has-key'], ['l' => 'no-key']],
                schema(int_schema('id', nullable: true), str_schema('l')),
            ))),
            JoinSide::of($batches(array_to_rows(
                [['user_id' => 1, 'r' => 'Alice']],
                schema(int_schema('user_id'), str_schema('r')),
            ))),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame(
            [
                ['id' => 1, 'l' => 'has-key', 'user_id' => 1, 'r' => 'Alice'],
                ['id' => null, 'l' => 'no-key', 'user_id' => null, 'r' => null],
            ],
            $joined,
        );
    }

    public function test_a_left_batch_wider_than_the_output_schema_is_projected_not_refused(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joiner = JoinerMother::of(join_on(['id' => 'user_id']), JoinType::left, new AdaptiveBackend());

        $joined = [];

        foreach ($joiner->join(
            JoinSide::of(
                $batches(array_to_rows(
                    [['id' => 404, 'extra' => 'drop-me']],
                    schema(int_schema('id'), str_schema('extra')),
                )),
                schema(int_schema('id')),
            ),
            JoinSide::of($batches(array_to_rows([['user_id' => 1]], schema(int_schema('user_id'))))),
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame([['id' => 404, 'user_id' => null]], $joined);
    }

    public function test_a_build_side_spanning_batches_is_joined_as_one(): void
    {
        $right = static function (): Generator {
            yield array_to_rows(
                [['user_id' => 1, 'name' => 'Alice']],
                schema(int_schema('user_id'), str_schema('name')),
            );
            yield array_to_rows([], schema(int_schema('user_id'), str_schema('name')));
            yield array_to_rows([['user_id' => 2, 'name' => 'Bob']], schema(int_schema('user_id'), str_schema('name')));
        };
        $left = static function (): Generator {
            yield array_to_rows([['id' => 2], ['id' => 1], ['id' => 3]], schema(int_schema('id')));
        };

        $joined = [];

        foreach (JoinerMother::of(join_on(['id' => 'user_id']), JoinType::left, new AdaptiveBackend())->join(
            JoinSide::of($left()),
            JoinSide::of($right()),
        ) as $batch) {
            $joined = [...$joined, ...$batch->toArray()];
        }

        static::assertSame(
            [
                ['id' => 2, 'user_id' => 2, 'name' => 'Bob'],
                ['id' => 1, 'user_id' => 1, 'name' => 'Alice'],
                ['id' => 3, 'user_id' => null, 'name' => null],
            ],
            $joined,
        );
    }

    public function test_swapped_unmatched_build_rows_are_emitted_in_chunks_of_batch_size(): void
    {
        $left = static function (): Generator {
            yield array_to_rows([
                ['id' => 1],
                ['id' => 2],
                ['id' => 3],
                ['id' => 4],
                ['id' => 5],
            ], schema(int_schema('id')));
        };
        $right = static function (): Generator {
            yield array_to_rows([['user_id' => 3]], schema(int_schema('user_id')));
        };

        $batches = [];

        foreach (JoinerMother::of(
            join_on(['id' => 'user_id']),
            JoinType::left,
            new AdaptiveBackend(),
            batchSize: new BatchSize(2),
        )->join(JoinSide::of($left()), JoinSide::of($right()), buildLeft: true) as $batch) {
            $batches[] = $batch->column('id')->values();
        }

        static::assertSame([[3], [1, 2], [4, 5]], $batches);
    }

    public function test_unmatched_build_rows_are_emitted_in_chunks_of_batch_size(): void
    {
        $left = static function (): Generator {
            yield array_to_rows([['id' => 3]], schema(int_schema('id')));
        };
        $right = static function (): Generator {
            yield array_to_rows([
                ['user_id' => 1],
                ['user_id' => 2],
                ['user_id' => 3],
                ['user_id' => 4],
                ['user_id' => 5],
            ], schema(int_schema('user_id')));
        };

        $batches = [];

        foreach (JoinerMother::of(
            join_on(['id' => 'user_id']),
            JoinType::right,
            new AdaptiveBackend(),
            batchSize: new BatchSize(2),
        )->join(JoinSide::of($left()), JoinSide::of($right())) as $batch) {
            $batches[] = $batch->toArray();
        }

        static::assertSame(
            [
                [['id' => 3, 'user_id' => 3]],
                [['id' => null, 'user_id' => 1], ['id' => null, 'user_id' => 2]],
                [['id' => null, 'user_id' => 4], ['id' => null, 'user_id' => 5]],
            ],
            $batches,
        );
    }

    public function test_a_probe_batch_missing_the_key_column_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Column "id" does not exist.');

        iterator_to_array(JoinerMother::of(join_on(['id' => 'user_id']), JoinType::inner)->join(
            JoinSide::of(
                (static function (): Generator {
                    yield array_to_rows([['other' => 1]], schema(int_schema('other')));
                })(),
            ),
            JoinSide::of(
                (static function (): Generator {
                    yield array_to_rows([['user_id' => 1]], schema(int_schema('user_id')));
                })(),
            ),
        ));
    }

    public function test_a_left_build_counts_the_right_probe_rows_and_is_busy_for_the_unmatched_rows(): void
    {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };
        $progress = new ProgressSpy();

        iterator_to_array(
            JoinerMother::of(
                join_on(['id' => 'user_id']),
                JoinType::left,
                progress: $progress->stage(StageName::join),
            )->join(
                JoinSide::of($batches(array_to_rows([
                    ['id' => 1],
                    ['id' => 2],
                    ['id' => 3],
                ], schema(int_schema('id'))))),
                JoinSide::of($batches(array_to_rows([['user_id' => 1]], schema(int_schema('user_id'))))),
                buildLeft: true,
            ),
            false,
        );

        static::assertSame(
            [['join', 'busy'], ['join', 'busy'], ['join', 1], ['join', 'busy']],
            $progress->advancedCalls(),
        );
    }

    /**
     * @param list<array<string, mixed>> $left
     * @param list<array<string, mixed>> $right
     * @param list<array<string, mixed>> $expected
     */
    #[DataProvider('key_matching_cases')]
    public function test_keys_match_as_the_condition_compares_them(
        Backend $backend,
        Expression $expression,
        JoinType $type,
        array $left,
        Schema $leftSchema,
        array $right,
        Schema $rightSchema,
        bool $buildLeft,
        array $expected,
    ): void {
        $batches = static function (Rows $rows): Generator {
            yield $rows;
        };

        $joined = [];

        foreach (JoinerMother::of($expression, $type, $backend)->join(
            JoinSide::of($batches(array_to_rows($left, $leftSchema, $backend))),
            JoinSide::of($batches(array_to_rows($right, $rightSchema, $backend))),
            $buildLeft,
        ) as $batch) {
            foreach ($batch->toArray() as $rowData) {
                $joined[] = $rowData;
            }
        }

        static::assertSame($expected, $joined);
    }
}
