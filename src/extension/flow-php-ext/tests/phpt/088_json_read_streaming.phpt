--TEST--
RustJsonOpenSource reads a JSON array and JSON lines in memory independent of the record count: one block, the largest record and one batch
--SKIPIF--
<?php if (!extension_loaded("flow_php")) die("skip flow_php extension not loaded"); ?>
--FILE--
<?php
require __DIR__ . '/bootstrap.php';

use Flow\ETL\Adapter\JSON\IO\Extractor\RustJsonOpenSource;
use Flow\ETL\Values\Column\RustBackend;
use Flow\Filesystem\Local\NativeLocalFilesystem;

use function Flow\ETL\DSL\{float_schema, int_schema, list_schema, schema, str_schema};
use function Flow\Filesystem\DSL\path;
use function Flow\Types\DSL\{type_list, type_string};

$backend = new RustBackend();
$schema = schema(int_schema('id'), str_schema('name'), list_schema('tags', type_list(type_string())), float_schema('score'));
$write = static function (string $file, int $records, bool $lines): void {
    $handle = fopen($file, 'wb');
    fwrite($handle, $lines ? '' : '[');

    for ($i = 0; $i < $records; $i += 1000) {
        $chunk = [];

        for ($j = $i; $j < min($records, $i + 1000); $j++) {
            $chunk[] = sprintf('{"id":%d,"name":"user %d","tags":["a","b%d"],"score":%d.5}', $j, $j, $j % 7, $j % 100);
        }

        fwrite($handle, ($i > 0 ? ($lines ? "\n" : ",\n") : '') . implode($lines ? "\n" : ",\n", $chunk));
    }

    fwrite($handle, $lines ? "\n" : "]\n");
    fclose($handle);
};
// rows read, PHP peak over the read, the most native bytes held while a batch was
$read = static function (string $file, bool $lines) use ($backend, $schema): array {
    gc_collect_cycles();
    memory_reset_peak_usage();
    $php = memory_get_usage(false);
    $rust = $backend->allocatedBytes();
    $held = 0;
    $rows = 0;
    $open = new RustJsonOpenSource((new NativeLocalFilesystem())->readFrom(path($file)), $lines, $file, '', 0);

    foreach ($open->batches($schema, 1000, $backend) as $batch) {
        $rows += $batch->count();
        $held = max($held, $backend->allocatedBytes() - $rust);
    }

    $open->close();
    unset($batch, $open);

    return [$rows, memory_get_peak_usage(false) - $php, $held];
};

// the Makefile phpt runner has no CLEAN section, so the files are removed here
foreach (['array' => false, 'lines' => true] as $label => $lines) {
    $file = sys_get_temp_dir() . "/flow_php_088_{$label}.json";
    $measured = [];

    try {
        foreach ([150_000, 300_000] as $records) {
            $write($file, $records, $lines);
            $measured[$records] = $read($file, $lines);
        }
    } finally {
        @unlink($file);
    }

    [$rows150, $php150, $rust150] = $measured[150_000];
    [$rows300, $php300, $rust300] = $measured[300_000];

    echo "{$label}: {$rows150} and {$rows300} rows, PHP peak ", $php300 <= $php150 + (1 << 15) ? 'bounded' : "{$php150} -> {$php300}",
        ', native held ', $rust300 <= $rust150 + (1 << 15) ? 'bounded' : "{$rust150} -> {$rust300}", "\n";
}
?>
--EXPECT--
array: 150000 and 300000 rows, PHP peak bounded, native held bounded
lines: 150000 and 300000 rows, PHP peak bounded, native held bounded
