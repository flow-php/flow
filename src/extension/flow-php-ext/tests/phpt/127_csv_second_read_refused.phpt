--TEST--
RustCSVOpenSource is read once: a second read of a string stream, of a local file or of a window of one is refused
--SKIPIF--
<?php if (!extension_loaded("flow_php")) die("skip flow_php extension not loaded"); ?>
--FILE--
<?php
require __DIR__ . '/bootstrap.php';

use Flow\ETL\Adapter\CSV\IO\Extractor\RustCSVOpenSource;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\Filesystem\Stream\NativeLocalSourceStream;
use Flow\Filesystem\Stream\RangeSourceStream;
use Flow\Filesystem\Stream\StringSourceStream;

use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\string_schema;
use function Flow\Filesystem\DSL\path;

$csv = "id,name\n1,a\n2,b\n";
$file = sys_get_temp_dir() . '/flow_php_127_' . getmypid() . '.csv';
file_put_contents($file, $csv);

$streams = [
    'string' => static fn() => new StringSourceStream(path('memory://orders.csv'), $csv),
    'local' => static fn() => NativeLocalSourceStream::open(path($file)),
    'window' => static fn() => new RangeSourceStream(NativeLocalSourceStream::open(path($file)), 0, strlen($csv)),
];
$batches = static fn(RustCSVOpenSource $open): int => count(iterator_to_array(
    $open->batches(schema(string_schema('id'), string_schema('name')), 10, new PhpBackend()),
    false,
));
$reads = [
    'columns' => static fn(RustCSVOpenSource $open): int => count($open->columns()),
    'records' => static fn(RustCSVOpenSource $open): int => count(iterator_to_array($open->records(), false)),
    'batches' => $batches,
];

foreach ($streams as $name => $stream) {
    foreach ($reads as $read => $first) {
        $open = new RustCSVOpenSource($stream(), ',', '"', '\\', true, true, true, null);
        echo $name, ' ', $read, ': ', $first($open), ', batches: ';

        try {
            echo $batches($open), "\n";
        } catch (Throwable $e) {
            echo $e::class, ': ', str_replace($file, 'orders.csv', $e->getMessage()), "\n";
        }
    }
}

unlink($file);
?>
--EXPECT--
string columns: 2, batches: Flow\ETL\Foundation\Exception\InvalidLogicException: The CSV source "memory://orders.csv" is already consumed. Open the file again to read it another time.
string records: 2, batches: Flow\ETL\Foundation\Exception\InvalidLogicException: The CSV source "memory://orders.csv" is already consumed. Open the file again to read it another time.
string batches: 1, batches: Flow\ETL\Foundation\Exception\InvalidLogicException: The CSV source "memory://orders.csv" is already consumed. Open the file again to read it another time.
local columns: 2, batches: Flow\ETL\Foundation\Exception\InvalidLogicException: The CSV source "file://orders.csv" is already consumed. Open the file again to read it another time.
local records: 2, batches: Flow\ETL\Foundation\Exception\InvalidLogicException: The CSV source "file://orders.csv" is already consumed. Open the file again to read it another time.
local batches: 1, batches: Flow\ETL\Foundation\Exception\InvalidLogicException: The CSV source "file://orders.csv" is already consumed. Open the file again to read it another time.
window columns: 2, batches: Flow\ETL\Foundation\Exception\InvalidLogicException: The CSV source "file://orders.csv" is already consumed. Open the file again to read it another time.
window records: 2, batches: Flow\ETL\Foundation\Exception\InvalidLogicException: The CSV source "file://orders.csv" is already consumed. Open the file again to read it another time.
window batches: 1, batches: Flow\ETL\Foundation\Exception\InvalidLogicException: The CSV source "file://orders.csv" is already consumed. Open the file again to read it another time.
