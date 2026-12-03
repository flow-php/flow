<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\GoogleSheet\Tests\Integration\IO\Extractor;

use Flow\ETL\Adapter\GoogleSheet\Tests\Context\GoogleSheetsContext;
use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\Foundation\Exception\InferredSchemaException;
use Flow\ETL\Foundation\Exception\SchemaValidationException;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Rows;
use PHPUnit\Framework\Attributes\TestWith;

use function array_map;
use function Flow\ETL\Adapter\GoogleSheet\from_google_sheet;
use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\date_schema;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\infer_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\string_schema;
use function iterator_to_array;
use function str_contains;
use function urldecode;

final class GoogleSheetExtractorTest extends FlowTestCase
{
    private GoogleSheetsContext $context;

    protected function setUp(): void
    {
        $this->context = new GoogleSheetsContext();
    }

    public function test_extract_expand_missing_columns(): void
    {
        $rows = df()
            ->read(from_google_sheet(
                $this->context->sheets(
                    __DIR__ . '/../../../Fixtures/sample-missing-columns.json',
                    __DIR__ . '/../../../Fixtures/missing-columns.json',
                ),
                '1234567890',
                'Sheet',
            )->withMissingColumnsAsNull(true))
            ->fetch()
            ->toArray();

        static::assertCount(4, $rows);

        foreach ($rows as $row) {
            static::assertCount(3, $row);
        }
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function test_extract_refuses_a_declared_column_the_sheet_lacks(bool $nullable): void
    {
        $this->expectException(SchemaValidationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Columns "id" declared by the schema are not in the header of google-sheet://1234567890/Sheet',
        );

        df()
            ->read(from_google_sheet(
                $this->context->sheets(__DIR__ . '/../../../Fixtures/extra-empty-rows.json'),
                '1234567890',
                'Sheet',
            )->withSchema(schema(string_schema('Header 1'), string_schema('Header 2'), int_schema('id', $nullable))))
            ->fetch();
    }

    public function test_extract_skip_extra_empty_rows(): void
    {
        $rows = df()
            ->read(from_google_sheet(
                $this->context->sheets(
                    __DIR__ . '/../../../Fixtures/sample-extra-empty-rows.json',
                    __DIR__ . '/../../../Fixtures/extra-empty-rows.json',
                ),
                '1234567890',
                'Sheet',
            ))
            ->fetch()
            ->toArray();

        static::assertCount(10, $rows);

        foreach ($rows as $row) {
            static::assertNotSame([], $row);
        }
    }

    public function test_extract_with_batches(): void
    {
        $extractor = from_google_sheet(
            $this->context->sheets(
                __DIR__ . '/../../../Fixtures/sample-batch.json',
                __DIR__ . '/../../../Fixtures/batch.json',
            ),
            '1234567890',
            'Sheet',
        );
        $extractor->withRowsPerPage(10);

        static::assertCount(19, df()->read($extractor)->fetch()->toArray());
    }

    public function test_extract_with_batches_containing_empty_rows(): void
    {
        $extractor = from_google_sheet(
            $this->context->sheets(
                __DIR__ . '/../../../Fixtures/sample-batch-empty-rows.json',
                __DIR__ . '/../../../Fixtures/batch-empty-rows.json',
            ),
            '1234567890',
            'Sheet',
        );
        $extractor->withRowsPerPage(10);

        static::assertCount(9, df()->read($extractor)->fetch()->toArray());
    }

    public function test_extract_with_batches_without_header(): void
    {
        $extractor = from_google_sheet(
            $this->context->sheets(
                __DIR__ . '/../../../Fixtures/sample-batch.json',
                __DIR__ . '/../../../Fixtures/batch.json',
            ),
            '1234567890',
            'Sheet',
        );
        $extractor->withRowsPerPage(10);
        $extractor->withHeader(false);

        static::assertCount(20, df()->read($extractor)->fetch()->toArray());
    }

    public function test_extract_refuses_a_row_with_an_extra_cell(): void
    {
        $this->expectException(CorruptedRecordException::class);
        $this->expectExceptionMessageIsOrContains('4 fields, the header has 3');

        df()
            ->read(from_google_sheet(
                $this->context->sheets(
                    __DIR__ . '/../../../Fixtures/sample-extra-columns.json',
                    __DIR__ . '/../../../Fixtures/extra-columns.json',
                ),
                '1234567890',
                'Sheet',
            ))
            ->fetch();
    }

    public function test_extract_with_limit(): void
    {
        $extractor = from_google_sheet(
            $this->context->sheets(
                __DIR__ . '/../../../Fixtures/sample-extra-columns.json',
                __DIR__ . '/../../../Fixtures/extra-columns.json',
            ),
            '1234567890',
            'Sheet',
        );
        $extractor->withBatchSize(1);

        static::assertCount(2, df()->read($extractor)->limit(2)->fetch()->toArray());
    }

    public function test_missing_columns_as_null_still_refuses_a_row_with_an_extra_cell(): void
    {
        $this->expectException(CorruptedRecordException::class);
        $this->expectExceptionMessageIsOrContains('4 fields, the header has 3');

        df()
            ->read(from_google_sheet(
                $this->context->sheets(
                    __DIR__ . '/../../../Fixtures/sample-extra-columns.json',
                    __DIR__ . '/../../../Fixtures/extra-columns.json',
                ),
                '1234567890',
                'Sheet',
            )->withMissingColumnsAsNull(true))
            ->fetch();
    }

    public function test_schema_is_inferred_before_any_row_is_read(): void
    {
        static::assertTrue(
            from_google_sheet(
                $this->context->sheets(__DIR__ . '/../../../Fixtures/sample-typed.json'),
                '1234567890',
                'Sheet',
            )
                ->schema()
                ->isSame(schema(
                    int_schema('id', true),
                    float_schema('price', true),
                    bool_schema('active', true),
                    date_schema('day', true),
                    str_schema('note', true),
                )),
        );

        $requests = $this->context->requests();
        static::assertCount(2, $requests);
        static::assertTrue(str_contains(urldecode((string) $requests[1]->getUri()), 'Sheet!A1:Z20'));
    }

    public function test_every_batch_carries_the_inferred_schema(): void
    {
        $extractor = from_google_sheet(
            $this->context->sheetsOfGrid(
                __DIR__ . '/../../../Fixtures/spreadsheet-large-grid.json',
                __DIR__ . '/../../../Fixtures/sample-typed.json',
                __DIR__ . '/../../../Fixtures/batch-typed.json',
            ),
            '1234567890',
            'Sheet',
        );

        /** @var array<Rows> $batches */
        $batches = iterator_to_array($extractor->withBatchSize(1)->extract(flow_context()->backend(), new Criteria()));

        static::assertSame([1, 1, 1], array_map(static fn(Rows $rows): int => $rows->count(), $batches));

        foreach ($batches as $rows) {
            static::assertTrue($rows->schema()->isSame($extractor->schema()));
        }

        $first = $batches[0]->toArray()[0];
        static::assertSame(1, $first['id']);
        static::assertSame(1.5, $first['price']);
        static::assertTrue($first['active']);
        static::assertNull($first['note']);
    }

    public function test_a_header_only_sheet_infers_nullable_strings_and_yields_nothing(): void
    {
        $extractor = from_google_sheet(
            $this->context->sheets(
                __DIR__ . '/../../../Fixtures/sample-header-only.json',
                __DIR__ . '/../../../Fixtures/batch-header-only.json',
            ),
            '1234567890',
            'Sheet',
        );

        static::assertTrue($extractor->schema()->isSame(schema(str_schema('id', true), str_schema('price', true))));
        static::assertCount(0, df()->read($extractor)->fetch());
    }

    public function test_an_empty_sheet_refuses_to_infer_a_schema_and_extracts_nothing(): void
    {
        $extractor = from_google_sheet(
            $this->context->sheets(
                __DIR__ . '/../../../Fixtures/sample-empty.json',
                __DIR__ . '/../../../Fixtures/batch-empty.json',
            ),
            '1234567890',
            'Sheet',
        );

        static::assertCount(0, iterator_to_array($extractor->extract(flow_context()->backend(), new Criteria())));

        $this->expectException(InferredSchemaException::class);
        $this->expectExceptionMessageIsOrContains(
            'from_google_sheet() has nothing to infer a schema from: spreadsheet "1234567890" sheet "Sheet" carries no '
            . 'column. Declare the schema with ->withSchema(...).',
        );

        $extractor->schema();
    }

    public function test_unformatted_values_keep_the_types_the_api_gave_them(): void
    {
        $extractor = from_google_sheet(
            $this->context->sheets(
                __DIR__ . '/../../../Fixtures/sample-unformatted.json',
                __DIR__ . '/../../../Fixtures/batch-unformatted.json',
            ),
            '1234567890',
            'Sheet',
        )->withOptions(['valueRenderOption' => 'UNFORMATTED_VALUE']);

        static::assertTrue(
            $extractor
                ->schema()
                ->isSame(schema(
                    int_schema('id', true),
                    float_schema('price', true),
                    bool_schema('active', true),
                    float_schema('day', true),
                    str_schema('note', true),
                )),
        );

        df()->read($extractor)->fetch();

        foreach ([1, 3] as $valuesRequest) {
            static::assertTrue(str_contains(
                (string) $this->context->requests()[$valuesRequest]->getUri(),
                'valueRenderOption=UNFORMATTED_VALUE',
            ));
        }
    }

    public function test_a_header_that_changed_since_the_sample_is_refused(): void
    {
        $this->expectException(InferredSchemaException::class);
        $this->expectExceptionMessageMatches('/unexpected \[comment\], missing \[note\]/');

        df()
            ->read(from_google_sheet(
                $this->context->sheetsOfGrid(
                    __DIR__ . '/../../../Fixtures/spreadsheet-large-grid.json',
                    __DIR__ . '/../../../Fixtures/sample-typed.json',
                    __DIR__ . '/../../../Fixtures/batch-typed-diverging.json',
                ),
                '1234567890',
                'Sheet',
            ))
            ->fetch();
    }

    public function test_a_value_past_the_sample_that_does_not_fit_is_refused(): void
    {
        $this->expectException(InferredSchemaException::class);
        $this->expectExceptionMessageMatches('/column "price"/');
        $this->expectExceptionMessageMatches('/offset 5 of google-sheet:\/\/1234567890\/Sheet/');

        df()
            ->read(from_google_sheet(
                $this->context->sheetsOfGrid(
                    __DIR__ . '/../../../Fixtures/spreadsheet-large-grid.json',
                    __DIR__ . '/../../../Fixtures/sample-typed.json',
                    __DIR__ . '/../../../Fixtures/batch-typed-misfit.json',
                ),
                '1234567890',
                'Sheet',
            )->inferSchema(infer_schema()->sampleSize(2)))
            ->fetch();
    }

    public function test_limit_still_pays_the_sample(): void
    {
        $extractor = from_google_sheet(
            $this->context->sheetsOfGrid(
                __DIR__ . '/../../../Fixtures/spreadsheet-large-grid.json',
                __DIR__ . '/../../../Fixtures/sample-typed.json',
                __DIR__ . '/../../../Fixtures/batch-typed.json',
            ),
            '1234567890',
            'Sheet',
        );
        $extractor->withBatchSize(1);

        static::assertCount(1, df()->read($extractor)->limit(1)->fetch()->toArray());
        static::assertCount(4, $this->context->requests());
    }
}
