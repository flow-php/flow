<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\JSON\IO\Extractor;

use Flow\ETL\Adapter\JSON\IO\JsonFraming;
use Flow\ETL\Foundation\Describe\ConfiguredFilesystem;
use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Extractor\File\SourceFile;
use Flow\Filesystem\Filesystem;
use Flow\Filesystem\SourceStream;
use Flow\Filesystem\Stream\RangeSourceStream;
use Generator;
use JsonMachine\Exception\PathNotFoundException;
use JsonMachine\Items;
use JsonMachine\JsonDecoder\ExtJsonDecoder;
use LimitIterator;
use SensitiveParameter;

use function array_all;
use function array_map;
use function constant;
use function count;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_enum;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function get_debug_type;
use function in_array;
use function is_array;
use function is_string;
use function iterator_to_array;
use function json_decode;
use function json_validate;
use function sprintf;
use function str_starts_with;
use function strlen;
use function strspn;
use function substr;
use function trim;

/**
 * The read of one listed file, for both the sample and the real read.
 */
final readonly class JsonFileReader implements Describable
{
    public const int BLOCK = 8 * 1024 * 1024;

    private const string C_ISSPACE = " \t\n\r\v\f";

    private const string JSON_WHITESPACE = " \t\n\r";

    private const string NOT_A_RECORD = 'the line is not one valid JSON object or array';

    /**
     * @var array{decoder: ExtJsonDecoder, pointer?: string}
     */
    private array $options;

    public function __construct(
        private Filesystem $filesystem,
        public JsonFraming $format,
        private ?string $pointer,
        private bool $pointerToColumnName,
    ) {
        $this->options = $pointer === null
            ? ['decoder' => new ExtJsonDecoder(true)]
            : ['decoder' => new ExtJsonDecoder(true), 'pointer' => $pointer];
    }

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(
            $rebuild->of($data['filesystem'] ?? null, ConfiguredFilesystem::class)->filesystem(),
            type_enum(JsonFraming::class)->assert(constant(
                JsonFraming::class . '::' . type_string()->assert($data['format'] ?? null),
            )),
            type_optional(type_string())->assert($data['pointer'] ?? null),
            type_boolean()->assert($data['pointer_to_column_name'] ?? null),
        );
    }

    public function describe(): ?Description
    {
        return Description::compose(
            self::class,
            [
                'filesystem' => new ConfiguredFilesystem($this->filesystem),
                'format' => $this->format->name,
                'pointer' => $this->pointer,
                'pointer_to_column_name' => $this->pointerToColumnName,
            ],
            extensions: ['json'],
        );
    }

    public function pointsInto(): bool
    {
        return $this->pointer !== null;
    }

    /**
     * $split when it narrows the read: Lines only, and not the one split that covers a whole file.
     */
    public function window(?FileSplit $split): ?FileSplit
    {
        return $split !== null
        && $this->format === JsonFraming::Lines
        && !($split->isFirst() && $split->length === null)
            ? $split
            : null;
    }

    /**
     * $first is the start of the stream, of any length.
     *
     * @return Generator<int, string>
     */
    public function chunks(SourceStream $stream, string $first): Generator
    {
        yield $first;

        for (
            $offset = strlen($first);
            ($chunk = $stream->read(self::BLOCK, $offset)) !== '';
            $offset += strlen($chunk)
        ) {
            yield $chunk;
        }
    }

    /**
     * A 0-byte stream is no JSON text and yields nothing
     *
     * A member is `mixed`, not an array: a document whose elements are scalars decodes to scalars, which sample()
     * refuses.
     *
     * @return Generator<mixed, mixed>
     */
    public function documentItems(SourceStream $stream): Generator
    {
        $first = $stream->read(self::BLOCK, 0);

        if ($first === '') {
            return;
        }

        if ($this->pointer !== null) {
            yield from new Items($this->chunks($stream, $first), $this->options)->getIterator();

            return;
        }

        yield from new JsonArrayElements(self::BLOCK)->of(
            $stream,
            $first,
            fn(int $skip): LimitIterator => new LimitIterator(
                new Items($this->chunks($stream, $first), $this->options)->getIterator(),
                $skip,
            ),
        );
    }

    /**
     * One line at a time, never re-split or re-joined, so a future byte-range unit stays alignable.
     *
     * @return Generator<mixed, mixed> the rows, and for a refused line the reason as a string
     */
    public function lineItems(SourceStream $stream, JsonReadProgress $read = new JsonReadProgress()): Generator
    {
        $offset = $stream instanceof RangeSourceStream ? $stream->start() : 0;
        // a window cut past the file's start cannot know how many lines came before it
        $number = $offset === 0 ? 0 : null;

        foreach ($stream->readLines(length: self::BLOCK) as $line) {
            $start = $offset;
            // readLines() strips the "\n" and hides whether the last line had one, so that line counts 1 byte more
            $offset += strlen($line) + 1;
            $read->add(strlen($line) + 1);

            if ($number !== null) {
                $number++;
            }

            $json = $start === 0 && str_starts_with($line, "\u{FEFF}") ? substr($line, 3) : $line;

            if (trim($json, self::C_ISSPACE) === '') {
                continue;
            }

            $read->recordAt($start, $number, $line);

            if ($this->pointer === null) {
                // @mago-ignore analysis:mixed-assignment
                $record = json_decode($json, true);

                yield is_array($record) ? $record : self::NOT_A_RECORD;

                continue;
            }

            $rows = $this->pointedRows($json, $this->pointer);

            if (is_string($rows)) {
                yield $rows;

                continue;
            }

            yield from $rows;
        }
    }

    /**
     * The empty-record skip lives here and nowhere else, so the sample and the read see the same rows.
     *
     * @param null|FileSplit $window the lines whose first byte lies in it, Lines only; null reads the file whole
     *
     * @return Generator<int, array<array-key, mixed>|string> a row, or the reason a line is refused
     */
    public function sample(
        SourceFile $source,
        JsonReadProgress $read = new JsonReadProgress(),
        ?FileSplit $window = null,
    ): Generator {
        $stream = $this->filesystem->readFrom($source->path);

        try {
            if ($window !== null && $this->format === JsonFraming::Lines) {
                $resync = new JsonLineResync();
                $stream = $window->window(
                    $stream,
                    $resync->after($stream, $window->start),
                    $window->length === null ? null : $resync->after($stream, $window->start + $window->length),
                );
            }

            $items = match ($this->format) {
                JsonFraming::Array, JsonFraming::ArrayLines => $this->documentItems($stream),
                JsonFraming::Lines => $this->lineItems($stream, $read),
            };

            $element = 0;

            // @mago-ignore analysis:mixed-assignment
            foreach ($items as $row) {
                if ($this->format !== JsonFraming::Lines) {
                    $read->recordAt(++$element, null, null);

                    if ($this->pointer !== null && $this->pointerToColumnName) {
                        $row = [$this->pointer => $row];
                    }
                } elseif (is_string($row)) {
                    yield $row;

                    continue;
                }

                if (!is_array($row)) {
                    throw new RuntimeException(sprintf(
                        'A JSON record must be an object or an array, %s given in "%s".',
                        get_debug_type($row),
                        $source->uri(),
                    ));
                }

                // {} decodes to []: a record with no fields is skipped - bug b80
                if (!count($row)) {
                    continue;
                }

                yield $row;
            }
        } finally {
            $stream->close();
        }
    }

    /**
     * @return list<mixed>|string the rows the pointer selects in the line, or the reason the line is refused
     */
    private function pointedRows(string $json, string $pointer): array|string
    {
        if (!json_validate($json) || !in_array($json[strspn($json, self::JSON_WHITESPACE)], ['{', '['], true)) {
            return self::NOT_A_RECORD;
        }

        try {
            $rows = iterator_to_array(Items::fromString($json, $this->options)->getIterator(), false);
        } catch (PathNotFoundException) {
            return sprintf('the pointer "%s" finds nothing in the line', $pointer);
        }

        if ($this->pointerToColumnName) {
            return array_map(static fn(mixed $row): array => [$pointer => $row], $rows);
        }

        return array_all($rows, static fn(mixed $row): bool => is_array($row))
            ? $rows
            : sprintf('the pointer "%s" gives a row that is not an object or array', $pointer);
    }
}
