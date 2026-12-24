<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\JSON\Tests\Integration\IO\Extractor;

use Flow\ETL\Adapter\JSON\IO\Extractor\JsonFileReader;
use Flow\ETL\Adapter\JSON\IO\Extractor\JsonReadProgress;
use Flow\ETL\Adapter\JSON\IO\JsonFraming;
use Flow\ETL\Adapter\JSON\Tests\Context\JsonFixtureContext;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Extractor\File\SourceFile;
use Flow\ETL\Tests\Context\MemoryFiles;
use Flow\ETL\Tests\Double\CountingFilesystem;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Stream\RangeSourceStream;
use Flow\Filesystem\Stream\StringSourceStream;
use Flow\Filesystem\Tests\Double\ReadRecordingSourceStream;
use JsonMachine\Items;
use JsonMachine\JsonDecoder\ExtJsonDecoder;
use PHPUnit\Framework\Attributes\TestWith;

use function array_column;
use function array_keys;
use function array_map;
use function array_slice;
use function count;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_list;
use function implode;
use function is_string;
use function iterator_to_array;
use function range;
use function sprintf;
use function str_repeat;

final class JsonFileReaderTest extends FlowTestCase
{
    public function test_chunks_starts_with_the_first_chunk_then_the_rest(): void
    {
        $filesystem = new NativeLocalFilesystem();
        $reader = JsonFixtureContext::reader();
        $source = JsonFixtureContext::source('timezones.json');

        $stream = $filesystem->readFrom($source->path);
        $chunks = iterator_to_array($reader->chunks($stream, $stream->read(8192, 0)), false);
        $stream->close();

        $whole = $filesystem->readFrom($source->path);
        $content = $whole->content();
        $whole->close();

        static::assertCount(2, $chunks);
        static::assertSame($content, implode('', $chunks));
    }

    public function test_a_window_of_lines_is_read_with_one_inner_read(): void
    {
        $recording = new ReadRecordingSourceStream(
            new StringSourceStream(path('memory://records.jsonl'), str_repeat("{\"id\":1}\n", 10_000)),
        );

        static::assertCount(9_999, iterator_to_array(
            JsonFixtureContext::reader(JsonFraming::Lines)->lineItems(new RangeSourceStream($recording, 9, 90_000)),
            false,
        ));
        static::assertCount(1, $recording->reads);
    }

    #[TestWith([null, '[%s]'])]
    #[TestWith(['/items', '{"items":[%s]}'])]
    public function test_a_document_is_read_across_block_boundaries(?string $pointer, string $document): void
    {
        $recording = new ReadRecordingSourceStream(
            new StringSourceStream(
                path('memory://records.json'),
                sprintf($document, implode(',', array_map(
                    static fn(int $id): string => '{"id":' . $id . ',"x":"' . str_repeat('x', 1024 * 1024) . '"}',
                    range(1, 9),
                ))),
            ),
        );

        static::assertSame(
            range(1, 9),
            array_column(
                type_list(type_array())
                    ->assert(iterator_to_array(
                        JsonFixtureContext::reader(pointer: $pointer)->documentItems($recording),
                        false,
                    )),
                'id',
            ),
        );
        static::assertSame([0, JsonFileReader::BLOCK], array_slice(array_column($recording->reads, 1), 0, 2));
    }

    public function test_a_document_yields_the_items_of_json_machine(): void
    {
        $reader = JsonFixtureContext::reader();
        $source = JsonFixtureContext::source('timezones.json');

        $rows = iterator_to_array($reader->sample($source), false);

        static::assertCount(247, $rows);
        static::assertSame(iterator_to_array(Items::fromFile($source->path->path(), [
            'decoder' => new ExtJsonDecoder(true),
        ]), false), $rows);
    }

    #[TestWith([JsonFraming::Array, 'empty_record.json'])]
    #[TestWith([JsonFraming::Lines, 'empty_record.jsonl'])]
    public function test_an_empty_record_is_skipped(JsonFraming $format, string $fixture): void
    {
        $reader = JsonFixtureContext::reader($format);

        $rows = iterator_to_array($reader->sample(JsonFixtureContext::source($fixture)), false);

        static::assertSame([['id' => 1], ['id' => 2]], $rows);
    }

    public function test_a_zero_byte_document_yields_nothing(): void
    {
        $counting = new CountingFilesystem(new NativeLocalFilesystem());
        $reader = JsonFixtureContext::reader(JsonFraming::Array, $counting);

        static::assertSame([], iterator_to_array($reader->sample(JsonFixtureContext::source('empty.json')), false));
        static::assertSame(1, $counting->closedStreams());
    }

    public function test_lines_without_a_pointer_make_the_line_the_row(): void
    {
        $filesystem = new NativeLocalFilesystem();
        $reader = JsonFixtureContext::reader(JsonFraming::Lines);

        $stream = $filesystem->readFrom(JsonFixtureContext::source('five_rows.jsonl')->path);
        $rows = iterator_to_array($reader->lineItems($stream), false);
        $stream->close();

        static::assertSame(
            [['id' => 1], ['id' => 2], ['id' => 3], ['id' => 4], ['id' => 5]],
            array_map(static fn(mixed $row): array => type_array()->assert($row), $rows),
        );
    }

    public function test_a_bom_on_the_first_line_is_skipped(): void
    {
        $filesystem = new NativeLocalFilesystem();
        $reader = JsonFixtureContext::reader(JsonFraming::Lines);

        $stream = $filesystem->readFrom(JsonFixtureContext::source('bom_first_line.jsonl')->path);
        $rows = iterator_to_array($reader->lineItems($stream), false);
        $stream->close();

        static::assertSame([['id' => 1], ['id' => 2]], $rows);
    }

    #[TestWith(['two_objects_on_a_line.jsonl', [1, ['id' => 2]]])]
    #[TestWith(['scalar_line.jsonl', [['id' => 1], 2]])]
    #[TestWith(['nul_line.jsonl', [['id' => 1], 2, ['id' => 2]]])]
    /**
     * @param list<array<string, int>|int> $expected the rows, and the line number of each corrupted record
     */
    public function test_a_line_that_is_not_one_object_or_array_is_a_corrupted_record(
        string $fixture,
        array $expected,
    ): void {
        $read = new JsonReadProgress();
        $items = [];

        foreach (JsonFixtureContext::reader(JsonFraming::Lines)->sample(
            JsonFixtureContext::source($fixture),
            $read,
        ) as $item) {
            if (is_string($item)) {
                static::assertSame('the line is not one valid JSON object or array', $item);
            }

            $items[] = is_string($item) ? $read->lastLine() : $item;
        }

        static::assertSame($expected, $items);
    }

    #[TestWith(['5'])]
    #[TestWith([' "items"'])]
    #[TestWith(['{"items":[{"a":2}]} 5'])]
    public function test_a_line_that_is_not_one_object_or_array_is_a_corrupted_record_under_a_pointer(
        string $line,
    ): void {
        $reader = JsonFixtureContext::reader(
            JsonFraming::Lines,
            MemoryFiles::with(['memory://a.jsonl' => "\u{FEFF}{\"items\":[{\"a\":1}]}\n{$line}\n \t[{\"a\":3}]\n"]),
            pointer: '',
        );

        $read = new JsonReadProgress();
        $items = [];

        foreach ($reader->sample(new SourceFile(path('memory://a.jsonl')), $read) as $item) {
            $items[] = is_string($item) ? [$item, $read->lastOffset(), $read->lastLine(), $read->lastRecord()] : $item;
        }

        static::assertSame(
            [[['a' => 1]], ['the line is not one valid JSON object or array', 23, 2, $line], ['a' => 3]],
            $items,
        );
    }

    #[TestWith(['{"other":1}', 'the pointer "/items" finds nothing in the line'])]
    #[TestWith(['[{"a":1}]', 'the pointer "/items" finds nothing in the line'])]
    #[TestWith(['{"items":5}', 'the pointer "/items" gives a row that is not an object or array'])]
    #[TestWith(['{"items":null}', 'the pointer "/items" gives a row that is not an object or array'])]
    #[TestWith(['{"items":[5]}', 'the pointer "/items" gives a row that is not an object or array'])]
    #[TestWith(['{"items":{"a":1}}', 'the pointer "/items" gives a row that is not an object or array'])]
    #[TestWith(['{"items":[{"a":2},5]}', 'the pointer "/items" gives a row that is not an object or array'])]
    public function test_a_line_the_pointer_cannot_read_is_one_corrupted_record(string $line, string $reason): void
    {
        $reader = JsonFixtureContext::reader(
            JsonFraming::Lines,
            MemoryFiles::with(['memory://a.jsonl' => "{$line}\n"]),
            pointer: '/items',
        );

        $read = new JsonReadProgress();

        static::assertSame(
            [$reason],
            iterator_to_array($reader->sample(new SourceFile(path('memory://a.jsonl')), $read), false),
        );
        static::assertSame([0, 1, $line], [$read->lastOffset(), $read->lastLine(), $read->lastRecord()]);
    }

    public function test_an_empty_selection_gives_no_rows(): void
    {
        $reader = JsonFixtureContext::reader(
            JsonFraming::Lines,
            MemoryFiles::with(['memory://a.jsonl' => "{\"items\":[]}\n"]),
            pointer: '/items',
        );

        static::assertSame([], iterator_to_array($reader->sample(new SourceFile(path('memory://a.jsonl'))), false));
    }

    public function test_the_pointer_as_a_column_keeps_a_scalar_and_refuses_a_line_without_it(): void
    {
        $reader = JsonFixtureContext::reader(
            JsonFraming::Lines,
            MemoryFiles::with(['memory://a.jsonl' => "{\"items\":5}\n{\"items\":\"a\"}\n{\"other\":1}\n"]),
            pointer: '/items',
            pointerToColumnName: true,
        );

        static::assertSame(
            [['/items' => 5], ['/items' => 'a'], 'the pointer "/items" finds nothing in the line'],
            iterator_to_array($reader->sample(new SourceFile(path('memory://a.jsonl'))), false),
        );
    }

    #[TestWith([JsonFraming::Array, 'nested_timezones.json', '/timezones', 247, 'name', ['Aruba', 'Afghanistan']])]
    #[TestWith([JsonFraming::Lines, 'pointer_lines.jsonl', '/items', 3, 'a', [1, 2, 3]])]
    public function test_the_pointer_selects_the_rows(
        JsonFraming $format,
        string $fixture,
        string $pointer,
        int $expectedRows,
        string $expectedKey,
        array $expectedHead,
    ): void {
        $reader = JsonFixtureContext::reader($format, pointer: $pointer);

        $rows = iterator_to_array($reader->sample(JsonFixtureContext::source($fixture)), false);
        $values = array_column(type_list(type_array())->assert($rows), $expectedKey);

        static::assertCount($expectedRows, $rows);
        static::assertSame($expectedHead, array_slice($values, 0, count($expectedHead)));
    }

    #[TestWith([JsonFraming::Array, 'nested_timezones.json', '/timezones', 247])]
    #[TestWith([JsonFraming::Lines, 'pointer_lines.jsonl', '/items', 3])]
    public function test_the_pointer_can_name_the_column(
        JsonFraming $format,
        string $fixture,
        string $pointer,
        int $expectedRows,
    ): void {
        $reader = JsonFixtureContext::reader($format, pointer: $pointer, pointerToColumnName: true);

        $rows = iterator_to_array($reader->sample(JsonFixtureContext::source($fixture)), false);

        static::assertCount($expectedRows, $rows);

        foreach ($rows as $row) {
            static::assertIsArray($row);
            static::assertSame([$pointer], array_keys($row));
            static::assertIsArray($row[$pointer]);
        }
    }

    #[TestWith([JsonFraming::Array, 'five_rows.json'])]
    #[TestWith([JsonFraming::Lines, 'five_rows.jsonl'])]
    public function test_sample_closes_its_stream_when_abandoned(JsonFraming $format, string $fixture): void
    {
        $counting = new CountingFilesystem(new NativeLocalFilesystem());
        $reader = JsonFixtureContext::reader($format, $counting);

        $rows = $reader->sample(JsonFixtureContext::source($fixture));
        $first = $rows->current();
        unset($rows);

        static::assertNotNull($first);
        static::assertSame(['id' => 1], $first);

        static::assertSame(1, $counting->readFromCalls);
        static::assertSame(1, $counting->closedStreams());
    }

    #[TestWith([JsonFraming::Array, 'five_rows.json'])]
    #[TestWith([JsonFraming::Lines, 'five_rows.jsonl'])]
    public function test_sample_yields_every_row_of_a_source(JsonFraming $format, string $fixture): void
    {
        $reader = JsonFixtureContext::reader($format);

        $rows = iterator_to_array($reader->sample(JsonFixtureContext::source($fixture)), false);

        static::assertSame([1, 2, 3, 4, 5], array_column(type_list(type_array())->assert($rows), 'id'));
    }

    #[TestWith(['blank_line.jsonl'])]
    #[TestWith(['whitespace_line.jsonl'])]
    #[TestWith(['crlf_blank_line.jsonl'])]
    #[TestWith(['trailing_blank_lines.jsonl'])]
    #[TestWith(['vertical_tab_line.jsonl'])]
    #[TestWith(['form_feed_line.jsonl'])]
    public function test_a_whitespace_only_line_is_skipped(string $fixture): void
    {
        $filesystem = new NativeLocalFilesystem();
        $reader = JsonFixtureContext::reader(JsonFraming::Lines);

        $stream = $filesystem->readFrom(JsonFixtureContext::source($fixture)->path);
        $rows = iterator_to_array($reader->lineItems($stream), false);
        $stream->close();

        static::assertSame([['id' => 1], ['id' => 2]], $rows);
    }

    public function test_a_whitespace_only_line_is_skipped_under_a_pointer(): void
    {
        $reader = JsonFixtureContext::reader(JsonFraming::Lines, pointer: '/items');

        $rows = iterator_to_array($reader->sample(JsonFixtureContext::source('pointer_blank_line.jsonl')), false);

        static::assertSame([1, 2], array_column(type_list(type_array())->assert($rows), 'a'));
    }

    #[TestWith(['[1, {"id":1}]', null])]
    #[TestWith(['{"id":1}', null])]
    #[TestWith(['{"items":[1]}', '/items'])]
    public function test_a_scalar_record_is_refused(string $content, ?string $pointer): void
    {
        $filesystem = MemoryFiles::with(['memory://scalar.json' => $content]);
        $reader = JsonFixtureContext::reader(JsonFraming::Array, $filesystem, pointer: $pointer);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'A JSON record must be an object or an array, int given in "memory://scalar.json".',
        );

        iterator_to_array($reader->sample(new SourceFile(path('memory://scalar.json'))), false);
    }

    public function test_a_string_element_of_a_document_is_refused_and_never_read_as_a_reason(): void
    {
        $reader = JsonFixtureContext::reader(JsonFraming::Array, MemoryFiles::with([
            'memory://scalar.json' => '["a"]',
        ]));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'A JSON record must be an object or an array, string given in "memory://scalar.json".',
        );

        iterator_to_array($reader->sample(new SourceFile(path('memory://scalar.json'))), false);
    }

    public function test_a_reader_over_the_local_filesystem_describes_and_rebuilds_equal(): void
    {
        $reader = new JsonFileReader(new NativeLocalFilesystem(), JsonFraming::Lines, '/items', true);
        $description = $reader->describe();

        static::assertNotNull($description);
        static::assertSame(
            ['format' => 'Lines', 'pointer' => '/items', 'pointer_to_column_name' => true],
            array_slice($description->data, 1),
        );
        static::assertEquals($reader, new Rebuild()->object(
            Description::fromArray($description->normalize()),
            JsonFileReader::class,
        ));
    }

    public function test_a_reader_over_a_memory_filesystem_does_not_describe(): void
    {
        static::assertNull(new JsonFileReader(memory_filesystem(), JsonFraming::Array, null, false)->describe());
    }

    public function test_the_reader_declares_json(): void
    {
        static::assertSame(
            ['json'],
            new JsonFileReader(new NativeLocalFilesystem(), JsonFraming::Array, null, false)->describe()?->extensions(),
        );
    }

    public function test_points_into_when_a_pointer_is_set(): void
    {
        static::assertTrue(
            new JsonFileReader(new NativeLocalFilesystem(), JsonFraming::Array, '/items', false)->pointsInto(),
        );
        static::assertFalse(
            new JsonFileReader(new NativeLocalFilesystem(), JsonFraming::Array, null, false)->pointsInto(),
        );
    }

    public function test_a_window_narrows_only_lines_and_never_the_split_of_a_whole_file(): void
    {
        $lines = new JsonFileReader(new NativeLocalFilesystem(), JsonFraming::Lines, null, false);
        $split = new FileSplit(path('file:///a.jsonl'), 10, 5);

        static::assertSame($split, $lines->window($split));
        static::assertNull($lines->window(null));
        static::assertNull($lines->window(new FileSplit(path('file:///a.jsonl'), 0, null)));
        static::assertNull(new JsonFileReader(new NativeLocalFilesystem(), JsonFraming::Array, null, false)->window(
            $split,
        ));
    }
}
