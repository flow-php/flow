--TEST--
RustParquetFileWriter::writeColumns() accepts, refuses and keeps what writeRows() does, for every write-acceptance cell and across flushed batches
--SKIPIF--
<?php if (!extension_loaded("arrow")) die("skip arrow extension not loaded"); ?>
--FILE--
<?php
require __DIR__ . '/bootstrap.php';

use Flow\Parquet\Engine\RustParquetEngine;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\Tests\Context\ColumnDoor;
use Flow\Parquet\Tests\Context\WriteAcceptance;

$outcome = static function (Schema $schema, array $rows, string $door): string {
    $stream = ColumnDoor::stream();
    $file = ColumnDoor::open(new RustParquetEngine(), $stream, $schema, Options::default());
    $refusal = 'written';

    try {
        $door === 'rows' ? $file->writeBatch($rows) : $file->writeColumns(ColumnDoor::columns($rows));
    } catch (Throwable $e) {
        $refusal = $e::class . ': ' . $e->getMessage();
    }

    $file->close();

    return $refusal . ' ' . var_export(ColumnDoor::read($stream), true);
};

$identical = 0;
$refused = 0;
$cells = 0;

foreach (WriteAcceptance::targets() as $target) {
    foreach (WriteAcceptance::inputs() as $input) {
        $schema = Schema::with(WriteAcceptance::target($target));
        // an accepted row before the cell: a refusal keeps it
        $rows = [['c' => null], ['c' => WriteAcceptance::input($input)]];
        $cells++;

        try {
            $rowsOutcome = $outcome($schema, $rows, 'rows');
            $columnsOutcome = $outcome($schema, $rows, 'columns');
        } catch (Throwable $e) {
            // a REQUIRED target refuses the null row before the cell is reached, through both doors
            $rowsOutcome = $columnsOutcome = $e::class;
        }

        $refused += (int) !str_starts_with($rowsOutcome, 'written');

        if ($rowsOutcome === $columnsOutcome) {
            $identical++;
        } else {
            echo "{$target} <- {$input}\n  rows:    {$rowsOutcome}\n  columns: {$columnsOutcome}\n";
        }
    }
}

echo "{$identical} of {$cells} cells identical, ", $refused > 0 ? 'some refused' : 'none refused', "\n";

$schema = Schema::with(FlatColumn::int32('a'), FlatColumn::int32('b'), FlatColumn::int32('c'));
$rows = array_map(static fn(int $i): array => ['a' => $i, 'b' => $i, 'c' => $i], range(0, 9));
$rows[7]['a'] = 'seven';
$rows[4]['c'] = 'four';
$rows[4]['b'] = 'four';

$rowsOutcome = $outcome($schema, $rows, 'rows');
echo 'refused cells: ', $rowsOutcome === $outcome($schema, $rows, 'columns') ? strtok($rowsOutcome, "\n") : 'DIFFERENT', "\n";

// the writer flushes every Options::WRITE_PASS_ROWS rows: row 999 holds a list, so the flush at 1000 and 2000 splits list columns
$rows = ColumnDoor::rows(2500);
var_dump($rows[999]['tags']);
$batch = ColumnDoor::stream();
$file = ColumnDoor::open(new RustParquetEngine(), $batch, ColumnDoor::schema(), Options::default());
$file->writeBatch($rows);
$file->close();
$door = ColumnDoor::stream();
$file = ColumnDoor::open(new RustParquetEngine(), $door, ColumnDoor::schema(), Options::default());
$file->writeColumns(ColumnDoor::columns($rows));
$file->close();
var_dump($batch->content() === $door->content());
var_dump(ColumnDoor::read($door) === $rows);

foreach ([['a' => [1, 2], 'b' => [1]], ['a' => 'no list']] as $columns) {
    try {
        ColumnDoor::open(new RustParquetEngine(), ColumnDoor::stream(), $schema)->writeColumns($columns);
    } catch (Throwable $e) {
        echo $e::class, ': ', $e->getMessage(), "\n";
    }
}
?>
--EXPECT--
624 of 624 cells identical, some refused
refused cells: Flow\Parquet\Exception\ValidationException: Column "b" row 4: expected int, got string array (
array(2) {
  [0]=>
  string(4) "t999"
  [1]=>
  string(4) "u999"
}
bool(true)
bool(true)
Flow\Parquet\Exception\InvalidArgumentException: writeColumns() takes lists of one length, got "a": 2, "b": 1
Flow\Parquet\Exception\InvalidArgumentException: arrow Parquet writer columns must be arrays
