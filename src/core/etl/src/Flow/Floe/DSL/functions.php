<?php

declare(strict_types=1);

namespace Flow\Floe\DSL;

use Flow\Documentation\Attribute\DocumentationDSL;
use Flow\Documentation\Attribute\Module;
use Flow\Documentation\Attribute\Type as DSLType;
use Flow\ETL\IO\Floe\FloeExtractor;
use Flow\ETL\IO\Floe\FloeLoader;
use Flow\ETL\Storage\Floe\FloeMerger;
use Flow\ETL\Storage\Floe\Options;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Column\Frame\Codec;
use Flow\ETL\Values\Column\Frame\NoopCodec;
use Flow\ETL\Values\Schema\Metadata;
use Flow\Filesystem\Filesystem;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Path;

use function array_map;
use function array_values;
use function Flow\Filesystem\DSL\path;
use function Flow\Filesystem\DSL\path_real;
use function is_array;
use function is_string;

/**
 * @param list<Path|string>|Path|string $path
 */
#[DocumentationDSL(module: Module::FLOE, type: DSLType::EXTRACTOR)]
function from_floe(
    string|Path|array $path,
    Codec $codec = new NoopCodec(),
    int $chunk_size = 8 * 1024 * 1024,
    Filesystem $filesystem = new NativeLocalFilesystem(),
): FloeExtractor {
    return new FloeExtractor(
        array_values(array_map(
            static fn(string|Path $item): Path => is_string($item) ? path_real($item) : $item,
            is_array($path) ? $path : [$path],
        )),
        $codec,
        $chunk_size,
        $filesystem,
    );
}

/**
 * @param Path|string $path
 */
#[DocumentationDSL(module: Module::FLOE, type: DSLType::LOADER)]
function to_floe(
    string|Path $path,
    ?Metadata $metadata = null,
    Options $options = new Options(),
    Filesystem $filesystem = new NativeLocalFilesystem(),
): FloeLoader {
    return new FloeLoader(is_string($path) ? path_real($path) : $path, $metadata, $options, $filesystem);
}

#[DocumentationDSL(module: Module::FLOE, type: DSLType::HELPER)]
function floe_options(int $buffer_size = 65536, Codec $codec = new NoopCodec()): Options
{
    return new Options($buffer_size, $codec);
}

/**
 * Merges several Floe files (same or append-compatible evolving schema) into one. Byte-splices frame
 * regions by default (O(bytes), no re-encode); compact re-encodes all rows into fewer sections.
 *
 * @param array<int, Path|string> $sources
 */
#[DocumentationDSL(module: Module::FLOE, type: DSLType::HELPER)]
function merge_floe(
    array $sources,
    string|Path $dest,
    Backend $backend,
    bool $compact = false,
    ?Metadata $metadata = null,
    Filesystem $filesystem = new NativeLocalFilesystem(),
): void {
    new FloeMerger($filesystem, $backend)->merge(
        array_map(static fn(string|Path $source): Path => is_string($source) ? path_real($source) : $source, $sources),
        is_string($dest) ? path($dest) : $dest,
        $compact,
        $metadata,
    );
}
