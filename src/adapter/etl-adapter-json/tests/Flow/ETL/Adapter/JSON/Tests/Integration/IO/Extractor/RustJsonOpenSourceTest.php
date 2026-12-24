<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\JSON\Tests\Integration\IO\Extractor;

use Flow\ETL\Adapter\JSON\IO\Extractor\JsonFileBatches;
use Flow\ETL\Adapter\JSON\IO\Extractor\PhpJsonOpenSource;
use Flow\ETL\Adapter\JSON\IO\Extractor\RustJsonOpenSource;
use Flow\ETL\Adapter\JSON\IO\JsonFraming;
use Flow\ETL\Adapter\JSON\Tests\Context\JsonFixtureContext;
use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\Foundation\Exception\InferredSchemaException;
use Flow\ETL\Foundation\Exception\SchemaMismatchException;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Extractor\File\SourceFile;
use Flow\ETL\IO\Inference\SchemaInference;
use Flow\ETL\Tests\Context\MemoryFiles;
use Flow\ETL\Tests\Double\CountingFilesystem;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Stream\RangeSourceStream;
use Flow\Filesystem\Stream\StringSourceStream;
use Flow\Filesystem\Tests\Double\ReadRecordingSourceStream;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\DSL\infer_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function iterator_to_array;
use function serialize;
use function str_repeat;
use function str_starts_with;
use function strlen;

#[RequiresPhpExtension('flow_php')]
final class RustJsonOpenSourceTest extends FlowTestCase
{
    #[DataProviderExternal(JsonFixtureContext::class, 'fixtures')]
    public function test_both_lanes_read_a_fixture_identically(string $fixture): void
    {
        // the orders fixtures (1 000 and 10 000 records) are sampled and read over their first 500 records only
        $orders = str_starts_with($fixture, 'orders_');
        $format = JsonFixtureContext::format($fixture);
        $schema = $orders
            ? JsonFixtureContext::infer($fixture, infer_schema()->sampleSize(500)->build())
            : JsonFixtureContext::infer($fixture);
        $source = JsonFixtureContext::source($fixture);
        $batchSize = $orders ? 100 : 2;
        $batches = $orders ? 5 : null;

        static::assertSame(
            JsonFixtureContext::outcome(
                new PhpJsonOpenSource(JsonFixtureContext::reader($format), $source),
                $schema,
                $batchSize,
                batches: $batches,
            ),
            JsonFixtureContext::outcome(
                JsonFixtureContext::open($format, $source),
                $schema,
                $batchSize,
                batches: $batches,
            ),
        );
    }

    /**
     * @return Generator<string, array{JsonFraming, string, Schema, ?SchemaInference}>
     */
    public static function refusal_cases(): Generator
    {
        $id = schema(int_schema('id'));

        yield 'array element refused under a declared schema' => [
            JsonFraming::Array,
            '[{"id":1},{"id":2},{"id":3},{"id":"n/a"},{"id":5}]',
            $id,
            null,
        ];
        yield 'array element refused past the sample' => [
            JsonFraming::Array,
            '[{"id":1},{"id":"n/a"}]',
            $id,
            new SchemaInference(1),
        ];
        yield 'lines refused and lacking a column under a declared schema' => [
            JsonFraming::Lines,
            "{\"id\":1}\r\n\n{\"id\":\"x\"}\n{\"other\":2}\n{\"id\":4}",
            $id,
            null,
        ];
        yield 'line refused past the sample' => [
            JsonFraming::Lines,
            "{\"id\":1}\n{\"id\":\"x\"}\n",
            $id,
            new SchemaInference(1),
        ];
        yield 'line with a key past the sample' => [
            JsonFraming::Lines,
            "{\"id\":1}\n\n{\"id\":2,\"c\":3}\n",
            $id,
            new SchemaInference(1),
        ];
        yield 'a malformed line before a line that does not cast' => [
            JsonFraming::Lines,
            "{\"id\":\n{\"id\":\"x\"}\n",
            $id,
            null,
        ];
        yield 'a line that does not cast before a malformed line' => [
            JsonFraming::Lines,
            "{\"id\":\"x\"}\n{\"id\":\n",
            $id,
            null,
        ];
        yield 'malformed lines only' => [
            JsonFraming::Lines,
            "{\"id\":\n5\n",
            $id,
            null,
        ];
        yield 'a malformed line before a line refused past the sample' => [
            JsonFraming::Lines,
            "{\"id\":1}\n{\"id\":2}\n{\"id\":\n{\"id\":\"x\"}\n",
            $id,
            new SchemaInference(1),
        ];
        yield 'a malformed first line with a BOM' => [
            JsonFraming::Lines,
            "\u{FEFF}{\"id\":\n{\"id\":2}\n",
            $id,
            null,
        ];
        yield 'a first line with a BOM that does not cast' => [
            JsonFraming::Lines,
            "\u{FEFF}{\"id\":\"x\"}\n",
            $id,
            null,
        ];
        yield 'a first line that holds only a BOM' => [
            JsonFraming::Lines,
            "\u{FEFF}\n{\"id\":2}\n",
            $id,
            null,
        ];
    }

    #[DataProvider('refusal_cases')]
    public function test_both_lanes_refuse_a_record_identically(
        JsonFraming $format,
        string $content,
        Schema $schema,
        ?SchemaInference $inference,
    ): void {
        $filesystem = memory_filesystem();
        $filesystem->writeTo(path('memory://records.json'))->append($content)->close();
        $source = new SourceFile(path('memory://records.json'));

        $native = JsonFixtureContext::outcome(
            JsonFixtureContext::open($format, $source, $filesystem),
            $schema,
            2,
            inference: $inference,
        );

        static::assertStringNotContainsString(SchemaMismatchException::class, $native);
        static::assertSame(
            JsonFixtureContext::outcome(
                new PhpJsonOpenSource(JsonFixtureContext::reader($format, $filesystem), $source),
                $schema,
                2,
                inference: $inference,
            ),
            $native,
        );
    }

    #[TestWith(['{"id":"x"}'])]
    #[TestWith(['{"id":3,"c":4}'])]
    public function test_a_line_refused_past_the_sample_is_numbered_without_the_malformed_lines_before_it(
        string $line,
    ): void {
        $filesystem = MemoryFiles::with(['memory://records.jsonl' => "{\"id\":1}\n{\"id\":\n{$line}\n"]);
        $source = new SourceFile(path('memory://records.jsonl'));
        $rowIndexes = [];

        foreach ([
            new PhpJsonOpenSource(JsonFixtureContext::reader(JsonFraming::Lines, $filesystem), $source),
            JsonFixtureContext::open(JsonFraming::Lines, $source, $filesystem),
        ] as $open) {
            try {
                iterator_to_array(
                    $open->batches(schema(int_schema('id')), 3, new PhpBackend(), new SchemaInference(1)),
                    false,
                );
            } catch (InferredSchemaException $e) {
                $mismatch = $e->getPrevious();
                static::assertInstanceOf(SchemaMismatchException::class, $mismatch);
                $rowIndexes[] = $mismatch->rowIndex;
            } finally {
                $open->close();
            }
        }

        static::assertSame([1, 1], $rowIndexes);
    }

    public function test_a_window_past_the_first_byte_names_a_refused_line_by_offset_alone(): void
    {
        $filesystem = memory_filesystem();
        $filesystem
            ->writeTo(path('memory://records.jsonl'))
            ->append("{\"id\":1}\n{\"id\":2}\n{\"id\":\"x\"}\n")
            ->close();
        $source = new SourceFile(path('memory://records.jsonl'));
        $split = new FileSplit(path('memory://records.jsonl'), 9, null);
        $reader = JsonFixtureContext::reader(JsonFraming::Lines, $filesystem);

        $native = JsonFixtureContext::outcome(
            new JsonFileBatches($filesystem, $reader)->open($source, $split),
            schema(int_schema('id')),
            2,
        );

        static::assertStringContainsString('i:1;i:18;i:2;N;', $native);
        static::assertSame(
            JsonFixtureContext::outcome(
                new PhpJsonOpenSource($reader, $source, $reader->window($split)),
                schema(int_schema('id')),
                2,
            ),
            $native,
        );
    }

    public function test_a_window_past_the_first_byte_names_a_malformed_line_by_offset_alone(): void
    {
        $filesystem = MemoryFiles::with([
            'memory://records.jsonl' => "{\"id\":1}\n\u{FEFF}{\"id\":2}\n{\"id\":\n",
        ]);
        $source = new SourceFile(path('memory://records.jsonl'));
        $split = new FileSplit(path('memory://records.jsonl'), 9, null);
        $reader = JsonFixtureContext::reader(JsonFraming::Lines, $filesystem);
        $reason = 'the line is not one valid JSON object or array';

        $php = JsonFixtureContext::outcome(
            new PhpJsonOpenSource($reader, $source, $reader->window($split)),
            schema(int_schema('id')),
            2,
        );

        static::assertSame(
            serialize([
                ['corrupted' => ['memory://records.jsonl', 9, null, $reason, "\u{FEFF}{\"id\":2}", null]],
                ['corrupted' => ['memory://records.jsonl', 21, null, $reason, '{"id":', null]],
            ]),
            $php,
        );
        static::assertSame($php, JsonFixtureContext::outcome(
            new JsonFileBatches($filesystem, $reader)->open($source, $split),
            schema(int_schema('id')),
            2,
        ));
    }

    public function test_a_window_of_lines_is_read_with_one_inner_read(): void
    {
        $recording = new ReadRecordingSourceStream(
            new StringSourceStream(path('memory://records.jsonl'), str_repeat("{\"id\":1}\n", 10_000)),
        );
        $open = new RustJsonOpenSource(
            new RangeSourceStream($recording, 9, 90_000),
            true,
            'memory://records.jsonl',
            '',
            0,
        );
        $rows = 0;

        foreach ($open->batches(schema(int_schema('id')), 5_000, new PhpBackend()) as $batch) {
            static::assertInstanceOf(Rows::class, $batch);
            $rows += $batch->count();
        }

        static::assertSame(9_999, $rows);
        static::assertCount(1, $recording->reads);
    }

    public function test_a_line_refused_past_the_first_block_keeps_its_offset_and_line(): void
    {
        $line = '{"id":1,"x":"' . str_repeat('x', 1024 * 1024) . "\"}\n";
        $filesystem = MemoryFiles::with([
            'memory://records.jsonl' => str_repeat($line, 9) . "{\"id\":\"x\"}\n{\"id\":2}\n",
        ]);
        $source = new SourceFile(path('memory://records.jsonl'));
        $seen = [];

        foreach ([
            'php' => new PhpJsonOpenSource(JsonFixtureContext::reader(JsonFraming::Lines, $filesystem), $source),
            'rust' => JsonFixtureContext::open(JsonFraming::Lines, $source, $filesystem),
        ] as $name => $open) {
            foreach ($open->batches(schema(int_schema('id')), 4, new PhpBackend()) as $batch) {
                $seen[$name][] = $batch instanceof CorruptedRecordException
                    ? [$batch->offset, $batch->lineNumber]
                    : $batch->count();
            }

            $open->close();
        }

        $expected = [4, 4, [9 * strlen($line), 10], 2];

        static::assertSame(['php' => $expected, 'rust' => $expected], $seen);
    }

    public function test_under_the_php_backend_no_native_column_survives(): void
    {
        $open = JsonFixtureContext::open(JsonFraming::Lines, JsonFixtureContext::source('parity_people.jsonl'));

        try {
            foreach ($open->batches(JsonFixtureContext::infer('parity_people.jsonl'), 2, new PhpBackend()) as $batch) {
                static::assertInstanceOf(Rows::class, $batch);

                foreach ($batch->columns() as $column) {
                    static::assertNotSame('Flow\ETL\Values\Column\RustColumn', $column::class);
                }
            }
        } finally {
            $open->close();
        }
    }

    public function test_close_after_a_partial_read_closes_the_stream(): void
    {
        $counting = new CountingFilesystem(new NativeLocalFilesystem());
        $open = JsonFixtureContext::open(JsonFraming::Array, JsonFixtureContext::source('five_rows.json'), $counting);

        foreach ($open->batches(schema(int_schema('id')), 2, new PhpBackend()) as $rows) {
            static::assertInstanceOf(Rows::class, $rows);
            static::assertSame([['id' => 1], ['id' => 2]], $rows->toArray());

            break;
        }

        $open->close();

        static::assertSame(1, $counting->readFromCalls);
        static::assertSame(1, $counting->closedStreams());
    }
}
