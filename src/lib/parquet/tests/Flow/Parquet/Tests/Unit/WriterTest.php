<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit;

use Flow\Filesystem\Stream\StringDestinationStream;
use Flow\Parquet\Engine\AdaptiveParquetEngine;
use Flow\Parquet\Engine\PhpParquetEngine;
use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\NestedColumn;
use Flow\Parquet\ParquetFile\Schema\Repetition;
use Flow\Parquet\Writer;
use PHPUnit\Framework\TestCase;
use ReflectionClass;

use function Flow\Filesystem\DSL\path;

final class WriterTest extends TestCase
{
    public function test_the_default_engine_writes(): void
    {
        $writer = new Writer();

        static::assertInstanceOf(
            AdaptiveParquetEngine::class,
            new ReflectionClass($writer)
                ->getProperty('engine')
                ->getValue($writer),
        );
    }

    public function test_php_factory_creates_writer_with_php_engine(): void
    {
        $writer = Writer::php();

        static::assertInstanceOf(
            PhpParquetEngine::class,
            new ReflectionClass($writer)
                ->getProperty('engine')
                ->getValue($writer),
        );
    }

    public function test_a_repeated_group_without_a_list_annotation_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Column outer.items: a REPEATED group without a LIST annotation cannot be written, declare it with NestedColumn::list()',
        );

        Writer::php()->writeStream(
            new StringDestinationStream(path('memory://file.parquet')),
            Schema::with(NestedColumn::struct('outer', [
                NestedColumn::struct('items', [FlatColumn::int32('a')], Repetition::REPEATED),
            ])),
            [['outer' => ['items' => [['a' => 1]]]]],
        );
    }
}
