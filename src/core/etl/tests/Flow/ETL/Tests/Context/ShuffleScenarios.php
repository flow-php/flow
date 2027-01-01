<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\IO\Loader;
use Flow\ETL\Operators\Join\HashJoin;
use Flow\ETL\Operators\Processor;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Planning\Physical\JoinStep;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Runtime\Launcher\CutReason;
use Flow\ETL\Runtime\Launcher\LaunchCut;
use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Runtime\Launcher\TaskLauncher;
use Flow\ETL\Runtime\Read\ParallelRead;
use Flow\ETL\Runtime\Shuffle\BucketNames;
use Flow\ETL\Runtime\Shuffle\RangeRouting;
use Flow\ETL\Runtime\Shuffle\Shuffle;
use Flow\ETL\Runtime\Shuffle\ShuffleLaunch;
use Flow\ETL\Runtime\Task\PartitionedRows;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Tests\Mother\HashJoinMother;
use Flow\ETL\Tests\Mother\PhysicalPlanMother;
use Flow\ETL\Tests\Mother\PipelinesMother;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Join\JoinType;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Flow\Filesystem\Path;
use Generator;
use LogicException;

use function array_map;
use function array_slice;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\from_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\join_on;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Floe\DSL\from_floe;
use function Flow\Types\DSL\type_instance_of;
use function usort;
use function var_export;

final class ShuffleScenarios
{
    /**
     * @param list<int> $values
     */
    public static function ids(array $values): Rows
    {
        return array_to_rows(array_map(static fn(int $id): array => ['id' => $id], $values), schema(int_schema('id')));
    }

    /**
     * @param int<0, 1> $leftRows the rows of each left file
     * @param int<0, 1> $rightRows the rows of each right file
     *
     * @return Generator<int, Rows, null|Signal, void>
     */
    public static function hashedJoinRows(
        Path $root,
        Launcher&TaskLauncher $launcher,
        RowsStorage $storage,
        Progress $read = new VoidProgress(),
        Progress $shuffle = new VoidProgress(),
        int $leftRows = 1,
        int $rightRows = 1,
    ): Generator {
        $leftSchema = schema(int_schema('id'));
        $rightSchema = schema(int_schema('id'), str_schema('r'));
        FloeFilesContext::writeFiles(native_local_filesystem(), [
            $root->suffix('/left-a.floe')->uri() => array_to_rows(
                array_slice([['id' => 1]], 0, $leftRows),
                $leftSchema,
            ),
            $root->suffix('/left-b.floe')->uri() => array_to_rows(
                array_slice([['id' => 2]], 0, $leftRows),
                $leftSchema,
            ),
            $root->suffix('/right-a.floe')->uri() => array_to_rows(
                array_slice([['id' => 1, 'r' => 'x']], 0, $rightRows),
                $rightSchema,
            ),
            $root->suffix('/right-b.floe')->uri() => array_to_rows(
                array_slice([['id' => 2, 'r' => 'y']], 0, $rightRows),
                $rightSchema,
            ),
        ]);
        $left = from_floe([$root->suffix('/left-a.floe'), $root->suffix('/left-b.floe')]);
        $right = PhysicalPlanMother::reading(from_floe([
            $root->suffix('/right-a.floe'),
            $root->suffix('/right-b.floe'),
        ]));
        $join = HashJoinMother::resident(join_on(['id' => 'id'], 'r_'), JoinType::right)->bind(
            $left->schema(),
            $right->schema(),
        )->step;
        $hashed = Shuffle::of(
            $join->distribution() ?? throw new LogicException('A bound equality join distributes'),
            $join,
        );

        return Launchers::launched(new ParallelRead($launcher, $storage)->rows(
            $left,
            flow_context(config_builder()->launcher($launcher)->build()),
            new Criteria(),
            new LaunchCut(
                new PipelineSteps(),
                null,
                new PipelineSteps(),
                CutReason::end,
                true,
                new ShuffleLaunch(
                    new Shuffle(
                        $hashed->routing,
                        $hashed->map,
                        $hashed->reduce,
                        $hashed->join,
                        $hashed->right,
                        $shuffle,
                    ),
                    new PipelineSteps(),
                    null,
                    new JoinStep($join, $right),
                ),
            ),
            $read,
        ));
    }

    public static function join(JoinType $type): HashJoin
    {
        return HashJoinMother::resident(join_on(['k' => 'k'], 'r_'), $type)->bind(
            self::leftSchema(),
            self::rightSchema(),
        )->step;
    }

    public static function joinStep(JoinType $type): JoinStep
    {
        $right = PhysicalPlanMother::reading(from_rows(array_to_rows(
            [['id' => 1, 'r' => 'x']],
            schema(int_schema('id'), str_schema('r')),
        )));

        return new JoinStep(
            HashJoinMother::resident(join_on(['id' => 'id'], 'r_'), $type)->bind(
                schema(int_schema('id')),
                $right->schema(),
            )->step,
            $right,
        );
    }

    public static function left(): Rows
    {
        return array_to_rows([
            ['k' => 1, 'l' => 'a'],
            ['k' => 2, 'l' => 'b'],
            ['k' => null, 'l' => 'c'],
            ['k' => 4, 'l' => 'd'],
        ], self::leftSchema());
    }

    public static function leftSchema(): Schema
    {
        return schema(int_schema('k', true), str_schema('l'));
    }

    /**
     * @param array<int, int> $rowsPerBucket
     *
     * @return array<string, mixed>
     */
    public static function partitioned(array $rowsPerBucket): array
    {
        return new PartitionedRows($rowsPerBucket)->normalize();
    }

    /**
     * @param list<JoinStep|Loader|Processor|Transformer> $steps
     */
    public static function prefix(array $steps): LaunchCut
    {
        return type_instance_of(LaunchCut::class)->assert(LaunchCut::of(PipelinesMother::plan($steps), flow_context()));
    }

    /**
     * @param list<JoinStep|Loader|Processor|Transformer> $steps
     */
    public static function countingPrefix(array $steps): LaunchCut
    {
        return type_instance_of(LaunchCut::class)->assert(LaunchCut::of(
            PipelinesMother::plan($steps, countsOnly: true),
            flow_context(),
        ));
    }

    public static function right(): Rows
    {
        return array_to_rows([
            ['k' => 1, 'r' => 'x'],
            ['k' => null, 'r' => 'y'],
            ['k' => 4, 'r' => 'z'],
            ['k' => 5, 'r' => 'w'],
        ], self::rightSchema());
    }

    public static function rightSchema(): Schema
    {
        return schema(int_schema('k', true), str_schema('r'));
    }

    /**
     * @param int<0, max> $split
     * @param list<int> $ids
     *
     * @return array<string, mixed>
     */
    public static function sortedRun(
        RangeRouting $routing,
        FilesystemRowsStorage $storage,
        int $split,
        array $ids,
    ): array {
        return $routing->output(new BucketNames('r'), 2, 2, $split)->write(
            GroupByContext::batches(...self::ids($ids)->chunks(4)),
            $storage,
            new PhpBackend(),
        );
    }

    /**
     * @param list<array<array-key, mixed>> $rows
     *
     * @return list<array<array-key, mixed>>
     */
    public static function sorted(array $rows): array
    {
        usort($rows, static fn(array $a, array $b): int => var_export($a, true) <=> var_export($b, true));

        return $rows;
    }

    public static function storage(): FilesystemRowsStorage
    {
        return new FilesystemRowsStorage(memory_filesystem(), path('memory://shuffle/'), new PhpBackend());
    }
}
