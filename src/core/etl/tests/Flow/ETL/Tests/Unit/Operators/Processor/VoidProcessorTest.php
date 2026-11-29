<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Operators\Processor;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Operators\Processor\VoidProcessor;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Rows;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class VoidProcessorTest extends FlowTestCase
{
    public function test_a_zero_batch_input_yields_the_declared_schema(): void
    {
        $declared = schema(int_schema('id'));

        /** @var list<Rows> $result */
        $result = iterator_to_array((new VoidProcessor($declared))->process(
            (static function () {
                yield from [];
            })(),
            flow_context()->backend(),
        ));

        static::assertCount(1, $result);
        static::assertEquals($declared, $result[0]->schema());
    }

    public function test_bind_returns_the_input_schema_and_declares_it_on_the_rebound_step(): void
    {
        $input = schema(int_schema('id'), str_schema('name'));
        $bound = (new VoidProcessor())->bind($input);

        static::assertEquals($input, $bound->output);
        static::assertEquals(new VoidProcessor($input), $bound->step);
    }

    public function test_discards_all_rows_and_yields_empty_batch(): void
    {
        /** @var list<Rows> $result */
        $result = iterator_to_array((new VoidProcessor())->process(
            (static function () {
                yield array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id')));
                yield array_to_rows([['id' => 3], ['id' => 4]], schema(int_schema('id')));
            })(),
            flow_context()->backend(),
        ));

        static::assertCount(1, $result);
        static::assertCount(0, $result[0]);
    }

    public function test_it_drains_every_batch_of_its_input(): void
    {
        $drained = 0;
        iterator_to_array((new VoidProcessor())->process(
            (static function () use (&$drained) {
                yield array_to_rows([['id' => 1]], schema(int_schema('id')));
                $drained++;
                yield array_to_rows([['id' => 2]], schema(int_schema('id')));
                $drained++;
            })(),
            flow_context()->backend(),
        ));

        static::assertSame(2, $drained);
    }

    public function test_a_processor_without_a_declared_schema_describes_a_null_schema(): void
    {
        static::assertEquals(VoidProcessor::fromDescription(['declared' => null], new Rebuild()), new VoidProcessor());
        static::assertSame(['declared' => null], (new VoidProcessor())->describe()?->normalize()['data'] ?? null);
    }

    public function test_handles_empty_input(): void
    {
        /** @var list<Rows> $result */
        $result = iterator_to_array((new VoidProcessor())->process(
            (static function () {
                yield from [];
            })(),
            flow_context()->backend(),
        ));

        static::assertCount(1, $result);
        static::assertCount(0, $result[0]);
    }
}
