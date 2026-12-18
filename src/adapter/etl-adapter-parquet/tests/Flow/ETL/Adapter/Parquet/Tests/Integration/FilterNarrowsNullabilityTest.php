<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Parquet\Tests\Integration;

use Flow\ETL\Tests\FlowIntegrationTestCase;

use function Flow\ETL\Adapter\Parquet\from_parquet;
use function Flow\ETL\Adapter\Parquet\to_parquet;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;

final class FilterNarrowsNullabilityTest extends FlowIntegrationTestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        df()
            ->read(from_array(
                [['a' => 1, 'b' => 10], ['a' => null, 'b' => 20], ['a' => 3, 'b' => 30], ['a' => 4, 'b' => null]],
                schema(int_schema('a', nullable: true), int_schema('b', nullable: true)),
            ))
            ->write(to_parquet($this->cacheDir->suffix('nullable.parquet')))
            ->run();
    }

    public function test_fully_pushed_is_not_null_narrows_plan_and_rows(): void
    {
        $filtered = df()
            ->read(from_parquet($this->cacheDir->suffix('nullable.parquet')))
            ->filter(ref('a')->isNotNull());
        $plan = $filtered->explain()->toString();

        static::assertStringContainsString('Filter: a IS NOT NULL', $plan);
        static::assertStringNotContainsString('Condition:', $plan);
        static::assertSame(['plan' => false, 'rows' => false], [
            'plan' => $filtered->schema()->get('a')->isNullable(),
            'rows' => $filtered->fetch()->schema()->get('a')->isNullable(),
        ]);
    }

    public function test_partially_pushed_filter_narrows_plan_and_rows(): void
    {
        $filtered = df()
            ->read(from_parquet($this->cacheDir->suffix('nullable.parquet')))
            ->filter(ref('a')->isNotNull()->and(ref('b')->lessThan(ref('a'))));
        $plan = $filtered->explain()->toString();
        $rows = $filtered->fetch()->schema();

        static::assertStringContainsString('Filter: a IS NOT NULL', $plan);
        static::assertStringContainsString('Condition: b < a', $plan);
        static::assertSame(['plan a' => false, 'plan b' => false, 'rows a' => false, 'rows b' => false], [
            'plan a' => $filtered->schema()->get('a')->isNullable(),
            'plan b' => $filtered->schema()->get('b')->isNullable(),
            'rows a' => $rows->get('a')->isNullable(),
            'rows b' => $rows->get('b')->isNullable(),
        ]);
    }
}
