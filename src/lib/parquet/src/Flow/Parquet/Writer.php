<?php

declare(strict_types=1);

namespace Flow\Parquet;

use Flow\Filesystem\DestinationStream;
use Flow\Filesystem\Stream\NativeLocalDestinationStream;
use Flow\Parquet\Engine\AdaptiveParquetEngine;
use Flow\Parquet\Engine\PhpParquetEngine;
use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\Exception\RuntimeException;
use Flow\Parquet\ParquetFile\Compressions;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\Column;
use Flow\Parquet\ParquetFile\Schema\NestedColumn;
use Throwable;

use function file_exists;
use function Flow\Filesystem\DSL\path;
use function unlink;

final class Writer
{
    private ?ParquetFileWriter $file = null;

    public function __construct(
        private readonly Compressions $compression = Compressions::SNAPPY,
        private readonly Options $options = new Options(),
        private readonly ParquetEngine $engine = new AdaptiveParquetEngine(),
    ) {
        match ($this->compression) {
            Compressions::UNCOMPRESSED,
            Compressions::SNAPPY,
            Compressions::BROTLI,
            Compressions::GZIP,
            Compressions::LZ4,
            Compressions::LZ4_RAW,
            Compressions::ZSTD,
                => null,
            default => throw new InvalidArgumentException(
                "Compression \"{$this->compression->name}\" is not supported yet",
            ),
        };
    }

    public static function php(Compressions $compression = Compressions::SNAPPY, Options $options = new Options()): self
    {
        return new self($compression, $options, new PhpParquetEngine());
    }

    public function __destruct()
    {
        if ($this->isOpen()) {
            $this->close();
        }
    }

    public function close(): void
    {
        $file = $this->file ?? throw new RuntimeException('Writer is not open');

        try {
            $file->close();
        } finally {
            $this->file = null;
        }
    }

    public function isOpen(): bool
    {
        return $this->file !== null;
    }

    public function open(string $path, Schema $schema): void
    {
        if ($this->isOpen()) {
            throw new RuntimeException('Writer is already open');
        }

        if (file_exists($path)) {
            throw new InvalidArgumentException("File {$path} already exists");
        }

        $this->assertWritable($schema->columns());
        $stream = NativeLocalDestinationStream::openBlank(path($path));

        try {
            $this->file = $this->engine->openForWrite($stream, $schema, $this->compression, $this->options);
        } catch (Throwable $exception) {
            $stream->close();
            unlink($path);

            throw $exception;
        }
    }

    public function openForStream(DestinationStream $stream, Schema $schema): void
    {
        $this->assertWritable($schema->columns());
        $this->file = $this->engine->openForWrite($stream, $schema, $this->compression, $this->options);
    }

    /**
     * @param iterable<array<array-key, mixed>> $rows
     */
    public function write(string $path, Schema $schema, iterable $rows): void
    {
        if (file_exists($path)) {
            throw new InvalidArgumentException("File {$path} already exists");
        }

        $this->assertWritable($schema->columns());
        $stream = NativeLocalDestinationStream::openBlank(path($path));

        try {
            $this->engine->writeRows($stream, $schema, $this->compression, $this->options, $rows);
        } catch (Throwable $exception) {
            $stream->close();
            unlink($path);

            throw $exception;
        }
    }

    /**
     * @param iterable<array<array-key, mixed>> $rows
     */
    public function writeBatch(iterable $rows): void
    {
        ($this->file ?? throw new RuntimeException('Writer is not open'))->writeBatch($rows);
    }

    /**
     * @param array<string, list<mixed>> $columns by top-level column name, every list of one length; a schema column
     *                                            the array lacks is written as nulls, a key the schema lacks is ignored
     */
    public function writeColumns(array $columns): void
    {
        ($this->file ?? throw new RuntimeException('Writer is not open'))->writeColumns($columns);
    }

    /**
     * @param array<array-key, mixed> $row
     */
    public function writeRow(array $row): void
    {
        ($this->file ?? throw new RuntimeException('Writer is not open'))->writeRow($row);
    }

    /**
     * @param iterable<array<array-key, mixed>> $rows
     */
    public function writeStream(DestinationStream $stream, Schema $schema, iterable $rows): void
    {
        $this->assertWritable($schema->columns());
        $this->engine->writeRows($stream, $schema, $this->compression, $this->options, $rows);
    }

    /**
     * @param array<Column> $columns
     */
    private function assertWritable(array $columns): void
    {
        foreach ($columns as $column) {
            if (!$column instanceof NestedColumn) {
                continue;
            }

            if ($column->isList() && $column->getListElement() === $column) {
                throw new InvalidArgumentException(
                    "Column {$column->flatPath()}: a REPEATED group without a LIST annotation cannot be written, declare it with NestedColumn::list()",
                );
            }

            $this->assertWritable($column->children());
        }
    }
}
