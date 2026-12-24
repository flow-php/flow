<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\JSON\Tests\Integration;

use Flow\ETL\Adapter\JSON\IO\JsonFraming;
use Flow\ETL\Adapter\JSON\Tests\Context\JsonFixtureContext;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\IO\Extractor\File\SourceFile;
use Flow\ETL\Tests\Context\MemoryFiles;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\RustIterator;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;

use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\Filesystem\DSL\path;
use function iterator_to_array;
use function preg_quote;
use function serialize;
use function str_repeat;

#[RequiresPhpExtension('flow_php')]
final class RustJsonRefusalTest extends FlowTestCase
{
    /**
     * @return Generator<string, array{JsonFraming, string, string}>
     */
    public static function malformed(): Generator
    {
        $deep = str_repeat('[', 512) . str_repeat(']', 512);

        yield 'a vertical tab between tokens' => [JsonFraming::Array, "[{\"id\":1}\v,{\"id\":2}]", 'at element 0: '];
        yield 'a trailing comma' => [JsonFraming::Array, '[{"id":1},]', 'at element 1: '];
        yield 'a missing comma' => [JsonFraming::Array, '[{"id":1} {"id":2}]', 'at element 0: '];
        yield 'content after the array' => [JsonFraming::Array, '[{"id":1}] x', 'at element 1: '];
        yield 'a truncated document' => [JsonFraming::Array, '[{"id":1}', 'at element 0: '];
        yield 'invalid UTF-8 in a skipped member of an element' => [
            JsonFraming::Array,
            "[{\"id\":1,\"skipped\":\"\xFF\"}]",
            'at element 0: ',
        ];
        yield 'a lone surrogate escape in a skipped member of an element' => [
            JsonFraming::Array,
            '[{"id":1,"skipped":"\\ud800"}]',
            'at element 0: Single unpaired UTF-16 surrogate in unicode escape',
        ];
        yield 'an element nested as deep as json_decode refuses' => [
            JsonFraming::Array,
            '[{"id":' . $deep . '}]',
            'at element 0: ',
        ];
    }

    #[DataProvider('malformed')]
    public function test_malformed_json_is_refused_naming_the_file_and_the_record(
        JsonFraming $format,
        string $content,
        string $record,
    ): void {
        $open = JsonFixtureContext::open($format, new SourceFile(path('memory://a.json')), MemoryFiles::with([
            'memory://a.json' => $content,
        ]));
        static::assertInstanceOf(RustIterator::class, $open->batches(schema(int_schema('id')), 2, new PhpBackend()));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageMatches(
            '/^' . preg_quote('Malformed JSON in "memory://a.json" ' . $record, '/') . '/',
        );

        try {
            iterator_to_array($open->batches(schema(int_schema('id', nullable: true)), 2, new PhpBackend()), false);
        } finally {
            $open->close();
        }
    }

    #[DataProviderExternal(JsonFixtureContext::class, 'malformed_lines')]
    public function test_a_malformed_line_is_a_corrupted_record(string $line): void
    {
        static::assertSame(
            serialize([
                ['corrupted' => [
                    'memory://a.jsonl',
                    9,
                    2,
                    'the line is not one valid JSON object or array',
                    $line,
                    null,
                ]],
                [['id' => 1]],
                [['id' => 3]],
            ]),
            JsonFixtureContext::outcome(
                JsonFixtureContext::open(
                    JsonFraming::Lines,
                    new SourceFile(path('memory://a.jsonl')),
                    MemoryFiles::with(['memory://a.jsonl' => "{\"id\":1}\n{$line}\n{\"id\":3}\n"]),
                ),
                schema(int_schema('id')),
                2,
            ),
        );
    }
}
