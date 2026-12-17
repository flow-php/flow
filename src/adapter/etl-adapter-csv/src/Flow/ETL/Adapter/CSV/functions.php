<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\CSV;

use DateTimeInterface;
use Flow\Documentation\Attribute\DocumentationDSL;
use Flow\Documentation\Attribute\DocumentationExample;
use Flow\Documentation\Attribute\Module;
use Flow\Documentation\Attribute\Type as DSLType;
use Flow\ETL\Adapter\CSV\IO\Extractor\CSVDetector;
use Flow\ETL\Adapter\CSV\IO\Extractor\CSVExtractor;
use Flow\ETL\Adapter\CSV\IO\Extractor\Detector\Option;
use Flow\ETL\Adapter\CSV\IO\Extractor\Detector\Options;
use Flow\ETL\Adapter\CSV\IO\Loader\CSVLoader;
use Flow\ETL\Values\Schema;
use Flow\Filesystem\Filesystem;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Path;
use Flow\Filesystem\SourceStream;

use function array_map;
use function array_values;
use function Flow\Filesystem\DSL\path_real;
use function is_array;
use function is_string;

/**
 * @param list<Path|string>|Path|string $path
 * @param bool $empty_to_null - @deprecated use $loader->withEmptyToNull() instead
 * @param bool $with_header - @deprecated use $loader->withHeader() instead
 * @param null|string $separator - @deprecated use $loader->withSeparator() instead
 * @param null|string $enclosure - @deprecated use $loader->withEnclosure() instead
 * @param null|string $escape - @deprecated use $loader->withEscape() instead
 * @param int<1, max> $characters_read_in_line - @deprecated use $loader->withCharactersReadInLine() instead
 * @param null|Schema $schema - @deprecated use $loader->withSchema() instead
 */
#[DocumentationDSL(module: Module::CSV, type: DSLType::EXTRACTOR)]
#[DocumentationExample(topic: 'reading', example: 'csv')]
function from_csv(
    string|Path|array $path,
    bool $with_header = true,
    bool $empty_to_null = true,
    ?string $separator = null,
    ?string $enclosure = null,
    ?string $escape = null,
    int $characters_read_in_line = 10 * 1024 * 1024,
    ?Schema $schema = null,
    Filesystem $filesystem = new NativeLocalFilesystem(),
): CSVExtractor {
    $loader = new CSVExtractor(
        array_values(array_map(
            static fn(string|Path $item): Path => is_string($item) ? path_real($item) : $item,
            is_array($path) ? $path : [$path],
        )),
        $filesystem,
    )
        ->withHeader($with_header)
        ->withEmptyToNull($empty_to_null)
        ->withCharactersReadInLine($characters_read_in_line);

    if ($separator !== null) {
        $loader->withSeparator($separator);
    }

    if ($enclosure !== null) {
        $loader->withEnclosure($enclosure);
    }

    if ($escape !== null) {
        $loader->withEscape($escape);
    }

    if ($schema !== null) {
        $loader->withSchema($schema);
    }

    return $loader;
}

/**
 * @param Path|string $uri
 * @param bool $with_header - @deprecated use $loader->withHeader() instead
 * @param string $separator - @deprecated use $loader->withSeparator() instead
 * @param string $enclosure - @deprecated use $loader->withEnclosure() instead
 * @param string $escape - @deprecated use $loader->withEscape() instead
 * @param string $new_line_separator - @deprecated use $loader->withNewLineSeparator() instead
 * @param string $datetime_format - @deprecated use $loader->withDateTimeFormat() instead
 */
#[DocumentationDSL(module: Module::CSV, type: DSLType::LOADER)]
function to_csv(
    string|Path $uri,
    bool $with_header = true,
    string $separator = ',',
    string $enclosure = '"',
    string $escape = '\\',
    string $new_line_separator = PHP_EOL,
    string $datetime_format = DateTimeInterface::ATOM,
    Filesystem $filesystem = new NativeLocalFilesystem(),
): CSVLoader {
    return new CSVLoader(is_string($uri) ? path_real($uri) : $uri, $filesystem)
        ->withHeader($with_header)
        ->withSeparator($separator)
        ->withEnclosure($enclosure)
        ->withEscape($escape)
        ->withNewLineSeparator($new_line_separator)
        ->withDateTimeFormat($datetime_format);
}

/**
 * @param SourceStream $stream - valid resource to CSV file
 * @param int<1, max> $lines - number of lines to read from CSV file, default 5, more lines means more accurate detection but slower detection
 * @param null|Option $fallback - fallback option to use when no best option can be detected, default is Option(',', '"', '\\')
 * @param null|Options $options - options to use for detection, default is Options::all()
 */
#[DocumentationDSL(module: Module::CSV, type: DSLType::HELPER)]
function csv_detect_separator(
    SourceStream $stream,
    int $lines = 5,
    ?Option $fallback = new Option(',', '"', '\\'),
    ?Options $options = null,
): Option {
    return new CSVDetector($stream, $fallback, $options)->detect($lines);
}
