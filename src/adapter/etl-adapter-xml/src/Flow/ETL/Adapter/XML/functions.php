<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\XML;

use Flow\Documentation\Attribute\DocumentationDSL;
use Flow\Documentation\Attribute\DocumentationExample;
use Flow\Documentation\Attribute\Module;
use Flow\Documentation\Attribute\Type as DSLType;
use Flow\ETL\Adapter\XML\IO\Extractor\XMLParserExtractor;
use Flow\ETL\Adapter\XML\IO\Loader\XMLLoader;
use Flow\ETL\Adapter\XML\IO\Loader\XMLWriter;
use Flow\ETL\Adapter\XML\IO\Loader\XMLWriter\StringXMLWriter;
use Flow\Filesystem\Filesystem;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Path;

use function array_map;
use function array_values;
use function Flow\Filesystem\DSL\path_real;
use function is_array;
use function is_string;

/**
 *  In order to iterate only over <element> nodes use `from_xml($file)->withXMLNodePath('root/elements/element')`.
 *
 *  <root>
 *    <elements>
 *      <element></element>
 *      <element></element>
 *    <elements>
 *  </root>
 *
 *  XML Node Path does not support attributes and it's not xpath, it is just a sequence
 *  of node names separated with slash.
 *
 * @param list<Path|string>|Path|string $path
 * @param string $xml_node_path - @deprecated use `from_xml($file)->withXMLNodePath($xmlNodePath)` method instead
 */
#[DocumentationDSL(module: Module::XML, type: DSLType::EXTRACTOR)]
#[DocumentationExample(topic: 'reading', example: 'xml')]
function from_xml(
    string|Path|array $path,
    string $xml_node_path = '',
    Filesystem $filesystem = new NativeLocalFilesystem(),
): XMLParserExtractor {
    return new XMLParserExtractor(
        array_values(array_map(
            static fn(string|Path $item): Path => is_string($item) ? path_real($item) : $item,
            is_array($path) ? $path : [$path],
        )),
        $filesystem,
    )->withXMLNodePath($xml_node_path);
}

/**
 * @param Path|string $path
 * @param string $root_element_name - @deprecated use `withRootElementName()` method instead
 * @param string $row_element_name - @deprecated use `withRowElementName()` method instead
 * @param string $attribute_prefix - @deprecated use `withAttributePrefix()` method instead
 * @param string $date_time_format - @deprecated use `withDateTimeFormat()` method instead
 * @param XMLWriter $xml_writer
 */
#[DocumentationDSL(module: Module::XML, type: DSLType::LOADER)]
function to_xml(
    string|Path $path,
    string $root_element_name = 'rows',
    string $row_element_name = 'row',
    string $attribute_prefix = '_',
    string $date_time_format = 'Y-m-d\TH:i:s.uP',
    XMLWriter $xml_writer = new StringXMLWriter(),
    Filesystem $filesystem = new NativeLocalFilesystem(),
): XMLLoader {
    return new XMLLoader(is_string($path) ? path_real($path) : $path, $xml_writer, $filesystem)
        ->withRootElementName($root_element_name)
        ->withRowElementName($row_element_name)
        ->withAttributePrefix($attribute_prefix)
        ->withDateTimeFormat($date_time_format);
}
