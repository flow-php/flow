<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\IO\Extractor\Memory;

use DateTimeImmutable;
use Flow\ETL\Foundation\Exception\InvalidLogicException;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Memory\SpilledRows;
use Flow\ETL\IO\Extractor\Memory\SpillState;
use Flow\ETL\Tests\Double\RecordingFilesystem;
use Flow\ETL\Tests\Fixtures\Enum\BackedStringEnum;
use Flow\ETL\Tests\Fixtures\Enum\BasicEnum;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Filesystem\Exception\RuntimeException;
use Flow\Filesystem\Testing\FilesystemOperation;
use Generator;
use PHPUnit\Framework\Attributes\DoesNotPerformAssertions;

use function array_filter;
use function array_slice;
use function count;
use function Flow\Filesystem\DSL\intercepted_filesystem;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function iterator_to_array;

final class SpilledRowsTest extends FlowTestCase
{
    public function test_a_fresh_sampler_writes_no_file(): void
    {
        $filesystem = memory_filesystem();
        $spill = new SpilledRows([['id' => 1]], $filesystem, path('memory://tmp'));

        static::assertSame(SpillState::Fresh, $spill->state());
        static::assertNull($filesystem->status($spill->path()));
    }

    public function test_a_replay_yields_the_rows_that_were_spilled(): void
    {
        $rows = [
            [
                'at' => new DateTimeImmutable('2024-01-01 09:00:00.123456'),
                'backed' => BackedStringEnum::one,
                'pure' => BasicEnum::two,
            ],
            [
                'nested' => ['a' => [1, 2, null], 'b' => null],
                'text' => "line one\nline two\r\nend",
                'binary' => "\x00\x01\xff binary",
            ],
        ];
        $spill = new SpilledRows($rows, memory_filesystem(), path('memory://tmp'));

        $spill->sniff(0, null, new VoidProgress());

        static::assertEquals($rows, iterator_to_array($spill->rows(), false));
    }

    public function test_a_spill_can_be_replayed_more_than_once(): void
    {
        $spill = new SpilledRows([['id' => 1], ['id' => 2]], memory_filesystem(), path('memory://tmp'));

        $spill->sniff(0, null, new VoidProgress());

        // The source was read once; the FILE it produced is re-readable, so repeated terminal
        // operations on the wrapping DataFrame behave the way they do for an array source.
        static::assertSame([['id' => 1], ['id' => 2]], iterator_to_array($spill->rows(), false));
        static::assertSame([['id' => 1], ['id' => 2]], iterator_to_array($spill->rows(), false));
        static::assertSame(SpillState::Spilled, $spill->state());
    }

    public function test_a_second_sniff_is_refused(): void
    {
        $spill = new SpilledRows([['id' => 1]], memory_filesystem(), path('memory://tmp'));

        $spill->sniff(0, null, new VoidProgress());

        $this->expectException(InvalidLogicException::class);
        $this->expectExceptionMessageIsOrContains('The dataset was already consumed');

        $spill->sniff(0, null, new VoidProgress());
    }

    public function test_a_source_that_throws_mid_spill_leaves_the_sampler_abandoned(): void
    {
        $filesystem = new RecordingFilesystem(memory_filesystem());

        /** @var callable(): Generator<int, array<string, mixed>> $source */
        $source = static function (): Generator {
            yield ['id' => 1];

            throw new RuntimeException('the source broke');
        };
        $spill = new SpilledRows($source(), $filesystem, path('memory://tmp'));

        try {
            $spill->sniff(0, null, new VoidProgress());
        } catch (RuntimeException) {
        }

        static::assertSame(SpillState::Abandoned, $spill->state());
        static::assertContains('close', $filesystem->calls);

        $path = $spill->path();

        static::assertNotNull($filesystem->status($path));

        unset($spill);

        static::assertNull($filesystem->status($path));
    }

    public function test_destruct_removes_a_spill_that_was_never_replayed(): void
    {
        $filesystem = memory_filesystem();
        $spill = new SpilledRows([['id' => 1]], $filesystem, path('memory://tmp'));
        $path = $spill->path();

        $spill->sniff(0, null, new VoidProgress());

        static::assertNotNull($filesystem->status($path));

        unset($spill);

        static::assertNull($filesystem->status($path));
    }

    public function test_destroying_a_fresh_sampler_removes_nothing(): void
    {
        $filesystem = new RecordingFilesystem(memory_filesystem());
        $spill = new SpilledRows([['id' => 1]], $filesystem, path('memory://tmp'));

        unset($spill);

        static::assertNotContains('rm', $filesystem->calls);
    }

    public function test_a_replay_abandoned_midway_can_be_replayed_again(): void
    {
        $spill = new SpilledRows([['id' => 1], ['id' => 2]], memory_filesystem(), path('memory://tmp'));
        $spill->sniff(0, null, new VoidProgress());

        foreach ($spill->rows() as $_row) {
            break;
        }

        static::assertSame([['id' => 1], ['id' => 2]], iterator_to_array($spill->rows(), false));
    }

    #[DoesNotPerformAssertions]
    public function test_destruct_swallows_a_filesystem_that_throws(): void
    {
        $spill = new SpilledRows(
            [['id' => 1]],
            intercepted_filesystem(memory_filesystem())->onCall(static function (FilesystemOperation $operation): void {
                if ($operation === FilesystemOperation::Rm) {
                    throw new RuntimeException('Cannot remove');
                }
            }),
            path('memory://tmp'),
        );

        $spill->sniff(0, null, new VoidProgress());

        unset($spill);
    }

    public function test_a_buffered_spill_writes_fewer_times_and_still_holds_every_row(): void
    {
        $filesystem = new RecordingFilesystem(memory_filesystem());

        /** @var callable(): Generator<int, array<string, mixed>> $source */
        $source = static function (): Generator {
            for ($id = 0; $id < 200; $id++) {
                yield ['id' => $id];
            }
        };
        $spill = new SpilledRows($source(), $filesystem, path('memory://tmp'));

        $spill->sniff(0, null, new VoidProgress());

        static::assertLessThan(
            200,
            count(array_filter($filesystem->calls, static fn(string $c): bool => $c === 'append')),
        );
        static::assertCount(200, iterator_to_array($spill->rows(), false));
    }

    public function test_each_row_is_written_before_the_next_is_pulled_when_unbuffered(): void
    {
        $filesystem = new RecordingFilesystem(memory_filesystem());

        /** @var callable(): Generator<int, array<string, mixed>> $source */
        $source = static function () use ($filesystem): Generator {
            foreach ([['id' => 1], ['id' => 2], ['id' => 3]] as $row) {
                $filesystem->record('pull');

                yield $row;
            }
        };
        $spill = new SpilledRows($source(), $filesystem, path('memory://tmp'), bufferSize: 1);

        $spill->sniff(0, null, new VoidProgress());

        static::assertSame(
            ['writeTo', 'pull', 'append', 'pull', 'append', 'pull', 'append', 'close'],
            $filesystem->calls,
        );
    }

    public function test_a_buffer_filled_exactly_by_one_row_is_written_at_once(): void
    {
        $filesystem = new RecordingFilesystem(memory_filesystem());

        /** @var callable(): Generator<int, array<string, mixed>> $source */
        $source = static function () use ($filesystem): Generator {
            foreach ([['id' => 1], ['id' => 2]] as $row) {
                $filesystem->record('pull');

                yield $row;
            }
        };
        $spill = new SpilledRows($source(), $filesystem, path('memory://tmp'), bufferSize: 29);

        $spill->sniff(0, null, new VoidProgress());

        static::assertSame(['writeTo', 'pull', 'append', 'pull', 'append', 'close'], $filesystem->calls);
    }

    public function test_a_replay_closes_the_file_it_read(): void
    {
        $filesystem = new RecordingFilesystem(memory_filesystem());
        $spill = new SpilledRows([['id' => 1]], $filesystem, path('memory://tmp'));
        $spill->sniff(0, null, new VoidProgress());
        $spilled = count($filesystem->calls);

        iterator_to_array($spill->rows(), false);

        static::assertSame(['readFrom', 'closeSource'], array_slice($filesystem->calls, $spilled));
    }

    public function test_rows_on_a_fresh_sampler_streams_the_source_once_and_writes_nothing(): void
    {
        $filesystem = memory_filesystem();
        $spill = new SpilledRows([['id' => 1], ['id' => 2]], $filesystem, path('memory://tmp'));

        static::assertSame([['id' => 1], ['id' => 2]], iterator_to_array($spill->rows(), false));
        static::assertNull($filesystem->status($spill->path()));
    }

    public function test_rows_refuses_an_abandoned_sampler(): void
    {
        /** @var callable(): Generator<int, array<string, mixed>> $source */
        $source = static function (): Generator {
            yield ['id' => 1];

            throw new RuntimeException('the source broke');
        };
        $spill = new SpilledRows($source(), memory_filesystem(), path('memory://tmp'));

        try {
            $spill->sniff(0, null, new VoidProgress());
        } catch (RuntimeException) {
        }

        $this->expectException(InvalidLogicException::class);
        $this->expectExceptionMessageIsOrContains('The dataset was already consumed');

        $spill->rows();
    }

    public function test_sniff_spills_every_row_and_reaches_the_spilled_state(): void
    {
        $filesystem = memory_filesystem();
        $spill = new SpilledRows([['id' => 1], ['id' => 2], ['id' => 3]], $filesystem, path('memory://tmp'));

        $spill->sniff(0, null, new VoidProgress());

        static::assertSame(SpillState::Spilled, $spill->state());
        static::assertCount(3, iterator_to_array($filesystem->readFrom($spill->path())->readLines("\n"), false));
    }

    public function test_sniff_refuses_a_consumed_source_up_front(): void
    {
        $spill = new SpilledRows([['id' => 1]], memory_filesystem(), path('memory://tmp'));

        $spill->sniff(0, null, new VoidProgress());

        $this->expectException(InvalidLogicException::class);
        $this->expectExceptionMessageIsOrContains('The dataset was already consumed');

        $spill->sniff(0, null, new VoidProgress());
    }

    public function test_the_row_budget_is_ignored_and_the_whole_source_is_still_spilled(): void
    {
        $filesystem = memory_filesystem();
        $spill = new SpilledRows([['id' => 1], ['id' => 2], ['id' => 3]], $filesystem, path('memory://tmp'));

        $spill->sniff(0, 1, new VoidProgress());

        static::assertCount(3, iterator_to_array($filesystem->readFrom($spill->path())->readLines("\n"), false));
    }

    public function test_the_spill_file_outlives_the_replay_and_is_removed_with_the_sampler(): void
    {
        $filesystem = memory_filesystem();
        $spill = new SpilledRows([['id' => 1]], $filesystem, path('memory://tmp'));
        $path = $spill->path();

        $spill->sniff(0, null, new VoidProgress());
        iterator_to_array($spill->rows(), false);

        static::assertSame(SpillState::Spilled, $spill->state());
        static::assertNotNull($filesystem->status($path));

        unset($spill);

        static::assertNull($filesystem->status($path));
    }

    public function test_the_spill_file_is_removed_after_an_abandoned_replay(): void
    {
        $filesystem = memory_filesystem();
        $spill = new SpilledRows([['id' => 1], ['id' => 2]], $filesystem, path('memory://tmp'));
        $path = $spill->path();

        $spill->sniff(0, null, new VoidProgress());

        foreach ($spill->rows() as $_row) {
            break;
        }

        unset($spill);

        static::assertNull($filesystem->status($path));
    }

    public function test_the_spill_is_one_unit_without_a_header(): void
    {
        $spill = new SpilledRows([['id' => 1]], memory_filesystem(), path('memory://tmp'));

        static::assertSame(1, $spill->units());
        static::assertSame([], $spill->names());
    }
}
