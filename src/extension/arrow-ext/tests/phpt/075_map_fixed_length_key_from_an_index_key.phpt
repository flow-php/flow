--TEST--
The arrow writer writes an integer key under a fixed length key as its decimal text and refuses a text of another length at close
--SKIPIF--
<?php if (!extension_loaded("arrow")) die("skip arrow extension not loaded"); ?>
--FILE--
<?php
require __DIR__ . '/bootstrap.php';

use Flow\Parquet\Engine\RustParquetEngine;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\MapKey;
use Flow\Parquet\ParquetFile\Schema\MapValue;
use Flow\Parquet\ParquetFile\Schema\NestedColumn;
use Flow\Parquet\Reader;
use Flow\Parquet\Tests\Context\MemoryParquetFile;
use Flow\Parquet\Tests\Context\ParquetRows;
use Flow\Parquet\Writer;

$schema = Schema::with(NestedColumn::map(
    'm',
    new MapKey(FlatColumn::fixedSizeByteArray('key', 4)->makeRequired()),
    MapValue::string(),
));

foreach ([1234, 1] as $key) {
    try {
        $read = ParquetRows::read(MemoryParquetFile::read(
            Reader::php(),
            MemoryParquetFile::written(new Writer(engine: new RustParquetEngine()), $schema, [['m' => [$key => 'x']]]),
        ), 10);
        echo $key, ': ', json_encode($read), "\n";
    } catch (Throwable $e) {
        echo $key, ': ', $e::class, ': ', $e->getMessage(), "\n";
    }
}
--EXPECT--
1234: [{"m":{"1234":"x"}}]
1: Flow\Parquet\Exception\RuntimeException: Parquet column "m" row 0 holds a value that is not 4 bytes long
