<?php

declare(strict_types=1);

namespace Flow\Filesystem\Tests\Unit\Local\Memory;

use Flow\Filesystem\Exception\FileChangedException;
use Flow\Filesystem\Exception\FileExistsException;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Local\Memory\Memory;
use Flow\Filesystem\Tests\Context\ReadLinesContext;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\TestCase;

use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function hash;
use function iterator_to_array;

final class MemoryStreamTest extends TestCase
{
    public function test_exclusive_stream_closes_once(): void
    {
        $memory = new Memory();
        $memory->for(path('memory://file.txt'))->append('first');
        $stream = $memory->exclusive(path('memory://file.txt'))->append('second');

        try {
            $stream->close();
            static::fail('Expected the existing path to be refused');
        } catch (FileExistsException) {
        }

        $stream->close();

        static::assertSame('first', $memory->for(path('memory://file.txt'))->content());
    }

    /**
     * @param non-empty-string $separator
     * @param null|int<1, max> $length
     * @param list<string> $expected
     */
    #[DataProviderExternal(ReadLinesContext::class, 'cases')]
    public function test_read_lines_conforms_to_the_source_stream_contract(
        string $content,
        string $separator,
        ?int $length,
        array $expected,
    ): void {
        $filesystem = memory_filesystem();
        $filesystem->writeTo(path('memory://lines.txt'))->append($content)->close();

        static::assertSame(
            $expected,
            iterator_to_array($filesystem->readFrom(path('memory://lines.txt'))->readLines($separator, $length)),
        );
    }

    public function test_chained_replace_uses_the_version_of_the_previous_one(): void
    {
        $filesystem = memory_filesystem();
        $filesystem->writeTo(path('memory://file.txt'))->append('first')->close();
        $second = $filesystem->replace(path('memory://file.txt'), hash('xxh128', 'first'))->append('second');
        $second->close();

        static::assertSame(hash('xxh128', 'second'), $second->version());

        $filesystem->replace(path('memory://file.txt'), $second->version())->append('third')->close();

        static::assertSame('third', $filesystem->readFrom(path('memory://file.txt'))->content());
    }

    public function test_second_replace_of_one_version_is_refused_and_has_no_version(): void
    {
        $filesystem = memory_filesystem();
        $filesystem->writeTo(path('memory://file.txt'))->append('first')->close();
        $winner = $filesystem->replace(path('memory://file.txt'), hash('xxh128', 'first'))->append('winner');
        $loser = $filesystem->replace(path('memory://file.txt'), hash('xxh128', 'first'))->append('loser');
        $winner->close();

        try {
            $loser->close();
            static::fail('Expected the second replace to be refused');
        } catch (FileChangedException) {
        }

        $loser->close();

        static::assertSame('winner', $filesystem->readFrom(path('memory://file.txt'))->content());

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'read memory://file.txt for its version, only replace() knows the version that it wrote',
        );

        $loser->version();
    }

    public function test_version_after_create_is_refused(): void
    {
        $stream = memory_filesystem()->create(path('memory://file.txt'))->append('first');
        $stream->close();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('only replace() knows the version that it wrote');

        $stream->version();
    }

    public function test_version_before_close_is_refused(): void
    {
        $filesystem = memory_filesystem();
        $filesystem->writeTo(path('memory://file.txt'))->append('first')->close();
        $stream = $filesystem->replace(path('memory://file.txt'), hash('xxh128', 'first'));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('only replace() knows the version that it wrote');

        $stream->version();
    }
}
