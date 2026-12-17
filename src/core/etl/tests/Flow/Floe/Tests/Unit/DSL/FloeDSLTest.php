<?php

declare(strict_types=1);

namespace Flow\Floe\Tests\Unit\DSL;

use Flow\ETL\IO\Floe\FloeExtractor;
use Flow\ETL\IO\Floe\FloeLoader;
use Flow\ETL\Tests\Double\CodecStub;
use PHPUnit\Framework\TestCase;

use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Floe\DSL\floe_options;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;

final class FloeDSLTest extends TestCase
{
    public function test_from_floe_builds_extractor_from_path(): void
    {
        $extractor = from_floe(path('memory://a.floe'), filesystem: memory_filesystem());

        static::assertInstanceOf(FloeExtractor::class, $extractor);
        static::assertSame('memory://a.floe', $extractor->sources()[0]->uri());
    }

    public function test_from_floe_resolves_string_path(): void
    {
        $extractor = from_floe(__DIR__ . '/example.floe');

        static::assertInstanceOf(FloeExtractor::class, $extractor);
        static::assertStringEndsWith('example.floe', $extractor->sources()[0]->path());
    }

    public function test_to_floe_builds_loader_from_path(): void
    {
        $memory = memory_filesystem();
        $loader = to_floe(path('memory://b.floe'), filesystem: $memory);

        static::assertInstanceOf(FloeLoader::class, $loader);
        static::assertSame('memory://b.floe', $loader->destination()->uri());
    }

    public function test_to_floe_resolves_string_path(): void
    {
        $loader = to_floe(__DIR__ . '/out.floe');

        static::assertInstanceOf(FloeLoader::class, $loader);
        static::assertStringEndsWith('out.floe', $loader->destination()->path());
    }

    public function test_to_floe_accepts_options(): void
    {
        $memory = memory_filesystem();
        $loader = to_floe(path('memory://opts.floe'), options: floe_options(), filesystem: $memory);

        static::assertInstanceOf(FloeLoader::class, $loader);
        static::assertSame('memory://opts.floe', $loader->destination()->uri());
    }

    public function test_floe_options_defaults(): void
    {
        $options = floe_options();

        static::assertSame(65_536, $options->bufferSize);
    }

    public function test_floe_options_with_custom_values(): void
    {
        $codec = new CodecStub(0x00);
        $options = floe_options(buffer_size: 4_096, codec: $codec);

        static::assertSame(4_096, $options->bufferSize);
        static::assertSame($codec, $options->codec);
    }
}
