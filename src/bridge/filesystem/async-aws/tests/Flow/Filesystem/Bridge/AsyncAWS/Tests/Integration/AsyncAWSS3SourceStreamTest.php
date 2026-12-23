<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\AsyncAWS\Tests\Integration;

use Closure;
use Flow\Filesystem\SourceStream;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function array_map;
use function bin2hex;
use function Flow\Filesystem\Bridge\AsyncAWS\DSL\aws_s3_filesystem;
use function Flow\Filesystem\DSL\path;
use function gzencode;
use function hash;
use function implode;
use function iterator_to_array;
use function range;
use function strlen;
use function substr;

final class AsyncAWSS3SourceStreamTest extends AsyncAWSS3TestCase
{
    public static function line_lengths(): Generator
    {
        yield [1];
        yield [7];
        yield [10];
        yield [20];
        yield [30];
        yield [40];
        yield [1024];
    }

    public static function reads(): Generator
    {
        yield 'content()' => [static fn(SourceStream $stream): string => $stream->content(), 0, null];
        yield 'read(100, 0)' => [static fn(SourceStream $stream): string => $stream->read(100, 0), 0, 100];
        yield 'read(100, 50)' => [static fn(SourceStream $stream): string => $stream->read(100, 50), 50, 100];
        yield 'iterate(1000)' => [
            static fn(SourceStream $stream): string => implode('', iterator_to_array($stream->iterate(1000), false)),
            0,
            null,
        ];
        yield 'readLines()' => [
            static fn(SourceStream $stream): string => implode("\n", iterator_to_array($stream->readLines(), false)),
            0,
            null,
        ];
    }

    /**
     * @param Closure(SourceStream): string $read
     */
    #[DataProvider('reads')]
    public function test_an_object_with_a_gzip_label_is_read_as_stored(Closure $read, int $offset, ?int $length): void
    {
        $stored = (string) gzencode(implode("\n", array_map(
            static fn(int $line): string => hash('xxh128', (string) $line),
            range(1, 200),
        )));
        $this
            ->s3Client()
            ->putObject([
                'Bucket' => $this->bucket(),
                'Key' => 'file.gz',
                'Body' => $stored,
                'ContentEncoding' => 'gzip',
            ])
            ->resolve();
        $fs = aws_s3_filesystem($this->bucket(), $this->s3Client());

        static::assertSame(
            bin2hex(substr($stored, $offset, $length)),
            bin2hex($read($fs->readFrom(path('aws-s3://file.gz')))),
        );
        static::assertSame(strlen($stored), $fs->readFrom(path('aws-s3://file.gz'))->size());
    }

    public function test_iterating_through_blob(): void
    {
        $content = <<<'TEXT'
            This is some
            multi line file
            that we are storing on azure blob
            TEXT;
        $this->givenFileExists(path('aws-s3://file.txt'), $content);

        $stream = aws_s3_filesystem($this->bucket(), $this->s3Client())->readFrom(path('aws-s3://file.txt'));

        static::assertSame($content, implode('', iterator_to_array($stream->iterate())));

        $stream->close();
    }

    public function test_reading_from_blob_by_limit_and_offset(): void
    {
        $content = <<<'TEXT'
            This is some
            multi line file
            that we are storing on azure blob
            TEXT;
        $this->givenFileExists(path('aws-s3://file.txt'), $content);

        $stream = aws_s3_filesystem($this->bucket(), $this->s3Client())->readFrom(path('aws-s3://file.txt'));

        static::assertSame($content, $stream->content());

        static::assertSame('This is some', $stream->read(12, 0));
        static::assertSame(12, strlen($stream->read(12, 0)));
        static::assertSame('multi line file', $stream->read(15, 13));
        static::assertSame(15, strlen($stream->read(15, 13)));
        static::assertSame('that we are storing on azure blob', $stream->read(33, 29));
        static::assertSame(33, strlen($stream->read(33, 29)));

        $stream->close();
    }

    #[DataProvider('line_lengths')]
    public function test_reading_lines_from_blob(int $lineLength): void
    {
        $content = <<<'TEXT'
            This is some
            multi line file
            that we are storing on azure blob
            TEXT;
        $this->givenFileExists(path('aws-s3://file.txt'), $content);

        $stream = aws_s3_filesystem($this->bucket(), $this->s3Client())->readFrom(path('aws-s3://file.txt'));

        static::assertSame($content, $stream->content());

        $lines = $stream->readLines(length: $lineLength > 0 ? $lineLength : null);
        static::assertSame('This is some', $lines->current());
        $lines->next();
        static::assertSame('multi line file', $lines->current());
        $lines->next();
        static::assertSame('that we are storing on azure blob', $lines->current());
        $lines->next();
        static::assertNull($lines->current());

        $stream->close();
    }

    public function test_reading_lines_with_falsy_values_preserves_all_lines(): void
    {
        $content = "header\n0\n\nvalue\n0\nlast";
        $this->givenFileExists(path('aws-s3://falsy.csv'), $content);

        $stream = aws_s3_filesystem($this->bucket(), $this->s3Client())->readFrom(path('aws-s3://falsy.csv'));

        $lines = iterator_to_array($stream->readLines());

        static::assertSame(['header', '0', '', 'value', '0', 'last'], $lines);

        $stream->close();
    }
}
