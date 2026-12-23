<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\AsyncAWS\Tests\Unit;

use Flow\Filesystem\Bridge\AsyncAWS\Options;
use Flow\Filesystem\Exception\InvalidArgumentException;
use Flow\Filesystem\Local\Permissions;
use Flow\Filesystem\Stream\Block\NativeLocalFileBlocksFactory;
use Flow\Filesystem\Stream\BlockFactory;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function sys_get_temp_dir;

final class OptionsTest extends TestCase
{
    public function test_block_factory_can_be_replaced(): void
    {
        $blockFactory = new NativeLocalFileBlocksFactory();

        static::assertSame(
            $blockFactory,
            new Options()
                ->withBlockFactory($blockFactory)
                ->blockFactory(),
        );
    }

    public function test_normalize_round_trips(): void
    {
        $options = new Options()
            ->withFileFastPath(false)
            ->withBulkDelete(false)
            ->withConditionalWrites()
            ->withBlockSize(6 * 1024 * 1024)
            ->withCopyPartSize(6 * 1024 * 1024);

        $normalized = $options->normalize();

        static::assertSame(
            [
                'block_location' => sys_get_temp_dir(),
                'block_permissions' => null,
                'bulk_delete' => false,
                'conditional_writes' => true,
                'copy_part_size' => 6 * 1024 * 1024,
                'file_fast_path' => false,
                'part_size' => 6 * 1024 * 1024,
            ],
            $normalized,
        );
        static::assertEquals($options, Options::fromArray($normalized));
    }

    public function test_the_default_part_size_round_trips(): void
    {
        $options = new Options();
        $normalized = $options->normalize();

        static::assertNotNull($normalized);
        static::assertEquals($options, Options::fromArray($normalized));
    }

    public function test_block_permissions_round_trip(): void
    {
        $options = new Options()->withBlockFactory(
            new NativeLocalFileBlocksFactory(sys_get_temp_dir(), Permissions::private()),
        );
        $normalized = $options->normalize();

        static::assertNotNull($normalized);
        static::assertSame(['file' => 0o600, 'directory' => 0o700], $normalized['block_permissions']);
        static::assertEquals($options, Options::fromArray($normalized));
    }

    public function test_a_custom_block_factory_does_not_normalize(): void
    {
        static::assertNull(
            new Options()
                ->withBlockFactory($this->createStub(BlockFactory::class))
                ->normalize(),
        );
    }

    public function test_from_array_refuses_a_missing_key(): void
    {
        $this->expectException(InvalidArgumentException::class);

        Options::fromArray(['block_location' => sys_get_temp_dir()]);
    }

    #[TestWith([5242879])]
    #[TestWith([5000000001])]
    public function test_copy_part_size_outside_5_mib_and_5_gb_is_rejected(int $bytes): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains("Copy part size must be between 5 MiB and 5 GB, got {$bytes} bytes");

        new Options()->withCopyPartSize($bytes);
    }

    #[TestWith([5242880])]
    #[TestWith([5000000000])]
    public function test_copy_part_size_at_5_mib_and_5_gb_is_accepted(int $bytes): void
    {
        static::assertSame(
            $bytes,
            new Options()
                ->withCopyPartSize($bytes)
                ->copyPartSize(),
        );
    }

    public function test_copy_part_size_defaults_to_256_mib(): void
    {
        static::assertSame(268435456, new Options()->normalize()['copy_part_size'] ?? null);
    }

    public function test_conditional_writes_are_disabled_by_default(): void
    {
        static::assertFalse(new Options()->conditionalWrites());
    }
}
