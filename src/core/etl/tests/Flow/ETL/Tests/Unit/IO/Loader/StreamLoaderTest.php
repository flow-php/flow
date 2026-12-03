<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\IO\Loader;

use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\IO\Loader\StreamLoader;
use Flow\ETL\IO\Loader\StreamLoader\Output;
use Flow\ETL\Tests\Context\CommandOutputNormalizer;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Filesystem\Stream\Mode;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\config;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\to_output;
use function Flow\ETL\DSL\to_stream;
use function ob_end_clean;
use function ob_get_contents;
use function ob_start;

final class StreamLoaderTest extends FlowTestCase
{
    public function test_columns_count_to_php_output_stream(): void
    {
        $loader = to_output(false, Output::column_count);

        ob_start();

        $loader->load(
            array_to_rows(
                [['id' => 1, 'name' => 'id_1'], ['id' => 2, 'name' => 'id_2'], ['id' => 3, 'name' => 'id_3']],
                schema(int_schema('id'), str_schema('name')),
            ),
            flow_context(config())->backend(),
        );
        $output = ob_get_contents() ?: '';
        ob_end_clean();

        CommandOutputNormalizer::assertCommandOutputIdentical(<<<'ASCII'
            Columns: 2

            ASCII, $output);
    }

    public function test_loading_data_into_invalid_stream(): void
    {
        $this->expectExceptionMessageIsOrContains("Can't open stream for url: php://qweqweqw in mode: w");
        $this->expectException(RuntimeException::class);

        $loader = to_stream('php://qweqweqw', 0);

        $loader->load(
            array_to_rows(
                [['id' => 1, 'name' => 'id_1'], ['id' => 2, 'name' => 'id_2'], ['id' => 3, 'name' => 'id_3']],
                schema(int_schema('id'), str_schema('name')),
            ),
            flow_context(config())->backend(),
        );
    }

    public function test_loading_rows_and_schema_into_output_stream(): void
    {
        $loader = to_output(false, Output::rows_and_schema);

        ob_start();

        $loader->load(
            array_to_rows(
                [['id' => 1, 'name' => 'id_1'], ['id' => 2, 'name' => 'id_2'], ['id' => 3, 'name' => 'id_3']],
                schema(int_schema('id'), str_schema('name')),
            ),
            flow_context(config())->backend(),
        );
        $output = ob_get_contents() ?: '';
        ob_end_clean();

        CommandOutputNormalizer::assertCommandOutputIdentical(<<<'ASCII'
            +----+------+
            | id | name |
            +----+------+
            |  1 | id_1 |
            |  2 | id_2 |
            |  3 | id_3 |
            +----+------+
            3 rows

            schema
            |-- id: integer
            |-- name: string

            ASCII, $output);
    }

    public function test_values_are_truncated_to_twenty_characters_by_default(): void
    {
        $rows = array_to_rows([['name' => 'abcdefghijklmnopqrstu']], schema(str_schema('name')));

        foreach ([new StreamLoader('php://output'), StreamLoader::output()] as $loader) {
            ob_start();

            try {
                $loader->load($rows, flow_context(config())->backend());

                static::assertStringContainsString('| abcdefghijklmnopqrst |', ob_get_contents() ?: '');
            } finally {
                ob_end_clean();
            }
        }
    }

    public function test_loading_rows_into_php_output_stream(): void
    {
        $loader = new StreamLoader('php://output', Mode::WRITE, 0);

        ob_start();

        $loader->load(
            array_to_rows(
                [['id' => 1, 'name' => 'id_1'], ['id' => 2, 'name' => 'id_2'], ['id' => 3, 'name' => 'id_3']],
                schema(int_schema('id'), str_schema('name')),
            ),
            flow_context(config())->backend(),
        );
        $output = ob_get_contents() ?: '';
        ob_end_clean();

        CommandOutputNormalizer::assertCommandOutputContains(<<<'TABLE'
            +----+------+
            | id | name |
            +----+------+
            |  1 | id_1 |
            |  2 | id_2 |
            |  3 | id_3 |
            +----+------+
            3 rows
            TABLE, $output);
    }

    public function test_loading_schema_into_php_output_stream(): void
    {
        $loader = new StreamLoader('php://output', Mode::WRITE, 0, Output::schema);

        ob_start();

        $loader->load(
            array_to_rows(
                [['id' => 1, 'name' => 'id_1'], ['id' => 2, 'name' => 'id_2'], ['id' => 3, 'name' => 'id_3']],
                schema(int_schema('id'), str_schema('name')),
            ),
            flow_context(config())->backend(),
        );
        $output = ob_get_contents() ?: '';
        ob_end_clean();

        CommandOutputNormalizer::assertCommandOutputIdentical(<<<'ASCII'
            schema
            |-- id: integer
            |-- name: string

            ASCII, $output);
    }

    public function test_rows_and_columns_count_to_php_output_stream(): void
    {
        $loader = to_output(false, Output::rows_and_column_count);

        ob_start();

        $loader->load(
            array_to_rows(
                [['id' => 1, 'name' => 'id_1'], ['id' => 2, 'name' => 'id_2'], ['id' => 3, 'name' => 'id_3']],
                schema(int_schema('id'), str_schema('name')),
            ),
            flow_context(config())->backend(),
        );
        $output = ob_get_contents() ?: '';
        ob_end_clean();

        CommandOutputNormalizer::assertCommandOutputIdentical(<<<'ASCII'
            Rows: 3, Columns: 2

            ASCII, $output);
    }

    public function test_rows_count_to_php_output_stream(): void
    {
        $loader = to_output(false, Output::rows_count);

        ob_start();

        $loader->load(
            array_to_rows(
                [['id' => 1, 'name' => 'id_1'], ['id' => 2, 'name' => 'id_2'], ['id' => 3, 'name' => 'id_3']],
                schema(int_schema('id'), str_schema('name')),
            ),
            flow_context(config())->backend(),
        );
        $output = ob_get_contents() ?: '';
        ob_end_clean();

        CommandOutputNormalizer::assertCommandOutputIdentical(<<<'ASCII'
            Rows: 3

            ASCII, $output);
    }
}
