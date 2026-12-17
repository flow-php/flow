<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Excel\DSL;

use Flow\Documentation\Attribute\DocumentationDSL;
use Flow\Documentation\Attribute\Module;
use Flow\Documentation\Attribute\Type as DSLType;
use Flow\ETL\Adapter\Excel\Functions\IsValidExcelSheetName;
use Flow\ETL\Adapter\Excel\IO\Extractor\ExcelExtractor;
use Flow\ETL\Adapter\Excel\IO\Loader\ExcelLoader;
use Flow\ETL\Functions\ScalarFunction;
use Flow\Filesystem\Filesystem;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Path;

use function array_map;
use function array_values;
use function Flow\Filesystem\DSL\path_real;
use function is_array;
use function is_string;

/**
 * @param list<Path|string>|Path|string $path
 */
#[DocumentationDSL(module: Module::EXCEL, type: DSLType::EXTRACTOR)]
function from_excel(string|Path|array $path, Filesystem $filesystem = new NativeLocalFilesystem()): ExcelExtractor
{
    return new ExcelExtractor(
        array_values(array_map(
            static fn(string|Path $item): Path => is_string($item) ? path_real($item) : $item,
            is_array($path) ? $path : [$path],
        )),
        $filesystem,
    );
}

#[DocumentationDSL(module: Module::EXCEL, type: DSLType::LOADER)]
function to_excel(string|Path $path, Filesystem $filesystem = new NativeLocalFilesystem()): ExcelLoader
{
    return new ExcelLoader(is_string($path) ? path_real($path) : $path, $filesystem);
}

#[DocumentationDSL(module: Module::EXCEL, type: DSLType::HELPER)]
function is_valid_excel_sheet_name(string|ScalarFunction $sheet_name): IsValidExcelSheetName
{
    return new IsValidExcelSheetName($sheet_name);
}
