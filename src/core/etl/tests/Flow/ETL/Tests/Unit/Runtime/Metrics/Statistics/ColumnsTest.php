<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Metrics\Statistics;

use Flow\ETL\Runtime\Metrics\Statistics\Columns;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\ColumnMother;
use InvalidArgumentException;

use function array_column;
use function array_is_list;
use function Flow\ETL\DSL\integer_schema;
use function Flow\ETL\DSL\string_schema;

final class ColumnsTest extends FlowTestCase
{
    public function test_columns_statistics(): void
    {
        $columns = new Columns();

        $columns->add(integer_schema('a'), ColumnMother::of(integer_schema('a'), [1]));
        $columns->add(integer_schema('a'), ColumnMother::of(integer_schema('a'), [100]));
        $columns->add(integer_schema('a'), ColumnMother::of(integer_schema('a'), [-5]));
        $columns->add(string_schema('b', true), ColumnMother::of(string_schema('b', true), ['a']));
        $columns->add(string_schema('b', true), ColumnMother::of(string_schema('b', true), ['some text']));
        $columns->add(string_schema('b', true), ColumnMother::of(string_schema('b', true), [null]));

        static::assertCount(2, $columns->all());
        static::assertSame(3, $columns->get('a')->distinctCount());
    }

    public function test_a_first_batch_is_counted_once_and_the_columns_are_listed(): void
    {
        $columns = new Columns();
        $columns->add(string_schema('b', true), ColumnMother::of(string_schema('b', true), [null]));
        $columns->add(integer_schema('a'), ColumnMother::of(integer_schema('a'), [1]));

        static::assertSame([1, true, true], [
            $columns->get('b')->nullCount(),
            array_is_list($columns->all()),
            array_is_list($columns->normalize()),
        ]);
    }

    public function test_get_non_existing_column(): void
    {
        $columns = new Columns();

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Column "non_existing" does not exist.');

        $columns->get('non_existing');
    }

    public function test_normalize_lists_every_column(): void
    {
        $columns = new Columns();
        $columns->add(integer_schema('a'), ColumnMother::of(integer_schema('a'), [1]));
        $columns->add(string_schema('b'), ColumnMother::of(string_schema('b'), ['x']));

        static::assertSame(['a', 'b'], array_column($columns->normalize(), 'name'));
    }
}
