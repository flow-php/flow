<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Foundation\Exception;

use Flow\ETL\Foundation\Exception\ColumnMismatchException;
use Flow\ETL\Foundation\Exception\InferredSchemaException;
use Flow\ETL\Foundation\Exception\SchemaMismatchException;
use Flow\ETL\Tests\FlowTestCase;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\Filesystem\DSL\path;

final class InferredSchemaExceptionTest extends FlowTestCase
{
    public function test_nothing_to_infer_from_names_the_source_the_reason_and_the_fix(): void
    {
        static::assertSame(
            'from_array() has nothing to infer a schema from: no row carries a column. Declare the schema with '
            . '->withSchema(...).',
            InferredSchemaException::nothingToInferFrom('from_array()', 'no row carries a column')->getMessage(),
        );
    }

    public function test_no_file_carries_a_column_names_the_one_path(): void
    {
        static::assertSame(
            'from_csv() has nothing to infer a schema from: no file matching "memory://empty/*.csv" carries a column. '
            . 'Declare the schema with ->withSchema(...).',
            InferredSchemaException::noFileCarriesAColumn('from_csv()', [path('memory://empty/*.csv')])->getMessage(),
        );
    }

    public function test_no_file_carries_a_column_names_three_paths(): void
    {
        static::assertSame(
            'from_csv() has nothing to infer a schema from: no file matching "memory://a.csv", "memory://b.csv", '
            . '"memory://c.csv" carries a column. Declare the schema with ->withSchema(...).',
            InferredSchemaException::noFileCarriesAColumn('from_csv()', [
                path('memory://a.csv'),
                path('memory://b.csv'),
                path('memory://c.csv'),
            ])->getMessage(),
        );
    }

    public function test_no_file_carries_a_column_names_three_paths_and_counts_the_rest(): void
    {
        static::assertSame(
            'from_csv() has nothing to infer a schema from: no file matching "memory://a.csv", "memory://b.csv", '
            . '"memory://c.csv" and 2 more carries a column. Declare the schema with ->withSchema(...).',
            InferredSchemaException::noFileCarriesAColumn('from_csv()', [
                path('memory://a.csv'),
                path('memory://b.csv'),
                path('memory://c.csv'),
                path('memory://d.csv'),
                path('memory://e.csv'),
            ])->getMessage(),
        );
    }

    public function test_columns_diverge_names_the_source_both_diffs_the_knobs_and_both_remedies(): void
    {
        $exception = InferredSchemaException::columnsDiverge(
            'file:///orders/part-02.csv',
            'file:///orders/part-01.csv',
            ['id', 'name', 'Zip'],
            ['id', 'name', 'w'],
            20_480,
            10,
        );

        static::assertStringContainsString('file:///orders/part-02.csv', $exception->getMessage());
        static::assertStringContainsString('unexpected [w]', $exception->getMessage());
        static::assertStringContainsString('missing [Zip]', $exception->getMessage());
        static::assertStringContainsString('at most 20480 rows over at most 10 sources', $exception->getMessage());
        static::assertStringContainsString('file:///orders/part-01.csv', $exception->getMessage());
        static::assertStringContainsString('->withSchema(...)', $exception->getMessage());
        static::assertStringContainsString('infer_schema()->unionByName()', $exception->getMessage());
    }

    public function test_files_diverge_names_both_files_the_difference_and_the_remedy(): void
    {
        static::assertSame(
            "Columns of file:///orders/part-02.parquet do not match the schema read from file:///orders/part-01.parquet:\n"
            . "  Unexpected Definitions: \n"
            . "    |-- extra<string>\n"
            . 'Read the files as one wider schema with ->unionByName().',
            InferredSchemaException::filesDiverge(
                'file:///orders/part-02.parquet',
                'file:///orders/part-01.parquet',
                "  Unexpected Definitions: \n    |-- extra<string>\n",
            )->getMessage(),
        );
    }

    public function test_unbounded_knobs_are_spelled_all_in_the_prose(): void
    {
        $exception = InferredSchemaException::columnsDiverge(
            'file:///orders/part-02.csv',
            'file:///orders/part-01.csv',
            ['id'],
            [],
            null,
            null,
        );

        static::assertStringContainsString('at most all rows over at most all sources', $exception->getMessage());
        static::assertStringContainsString('unexpected [], missing [id]', $exception->getMessage());
    }

    public function test_a_row_past_the_sample_names_its_source_position_and_the_way_out(): void
    {
        $mismatch = new SchemaMismatchException(3, ColumnMismatchException::valueDoesNotMatch('code', 'integer', 'x'));
        $exception = InferredSchemaException::whenPastTheSample('from_array()', 2, $mismatch);

        static::assertInstanceOf(InferredSchemaException::class, $exception);
        static::assertSame(
            'Row 3 of from_array() does not fit the schema inferred from its first 2 rows: column "code": could not '
            . "convert 'x' (string) to integer. Infer from every row with ->inferSchema(infer_schema()->everyRow()), "
            . 'or declare the schema with ->withSchema(...).',
            $exception->getMessage(),
        );
        static::assertSame($mismatch, $exception->getPrevious());
    }

    #[TestWith([null])]
    #[TestWith([5])]
    public function test_a_refusal_the_sample_does_not_explain_stays_the_gate_s_own(?int $sampleSize): void
    {
        $mismatch = new SchemaMismatchException(1, ColumnMismatchException::valueDoesNotMatch('code', 'integer', 'x'));

        static::assertSame($mismatch, InferredSchemaException::whenPastTheSample(
            'from_array()',
            $sampleSize,
            $mismatch,
        ));
    }

    public function test_a_file_record_outside_the_sample_names_its_uri_offset_line_and_both_ways_out(): void
    {
        $mismatch = new SchemaMismatchException(0, ColumnMismatchException::unexpectedColumn('c'));
        $exception = InferredSchemaException::outsideTheSample('file:///a.jsonl', 23, 2, 1000, $mismatch);

        static::assertSame(
            'Record at offset 23, line 2, of file:///a.jsonl does not fit the schema inferred from a sample of 1000 rows: '
            . 'column "c" is not declared by the schema. Infer from more rows and files with '
            . '->inferSchema(infer_schema()->sampleSize(...)->filesToSniff(...)), or declare the schema with ->withSchema(...).',
            $exception->getMessage(),
        );
        static::assertSame($mismatch, $exception->getPrevious());
    }

    public function test_a_record_outside_the_sample_without_a_line_and_an_unbounded_sample(): void
    {
        $exception = InferredSchemaException::outsideTheSample(
            'file:///a.xlsx',
            7,
            null,
            null,
            new SchemaMismatchException(0, ColumnMismatchException::missingColumn('id')),
        );

        static::assertStringStartsWith(
            'Record at offset 7 of file:///a.xlsx does not fit the schema inferred from a sample of all rows',
            $exception->getMessage(),
        );
    }
}
