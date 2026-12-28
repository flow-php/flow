--TEST--
The arrow writer writes an integer key of a PHP array under a text key map as its decimal text
--SKIPIF--
<?php if (!extension_loaded("arrow")) die("skip arrow extension not loaded"); ?>
--FILE--
<?php
require __DIR__ . '/bootstrap.php';

use Flow\Parquet\Engine\RustParquetEngine;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\MapKey;
use Flow\Parquet\ParquetFile\Schema\MapValue;
use Flow\Parquet\ParquetFile\Schema\NestedColumn;
use Flow\Parquet\Reader;
use Flow\Parquet\Tests\Context\MemoryParquetFile;
use Flow\Parquet\Tests\Context\ParquetRows;
use Flow\Parquet\Writer;

$bytes = MemoryParquetFile::written(
    new Writer(engine: new RustParquetEngine()),
    Schema::with(NestedColumn::map('m', MapKey::string(), MapValue::string())),
    [['m' => [1 => 'x', 'b' => 'y']], ['m' => [-1 => 'a']]],
);

foreach (['arrow' => new Reader(engine: new RustParquetEngine()), 'php' => Reader::php()] as $name => $reader) {
    echo $name, ': ', preg_replace('/\s+/', ' ', var_export(ParquetRows::read(MemoryParquetFile::read($reader, $bytes), 10), true)), "\n";
}
--EXPECT--
arrow: array ( 0 => array ( 'm' => array ( 1 => 'x', 'b' => 'y', ), ), 1 => array ( 'm' => array ( -1 => 'a', ), ), )
php: array ( 0 => array ( 'm' => array ( 1 => 'x', 'b' => 'y', ), ), 1 => array ( 'm' => array ( -1 => 'a', ), ), )
