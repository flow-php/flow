--TEST--
a negative integer key of a text key map keeps its sign beside a value the PHP lane casts
--SKIPIF--
<?php if (!extension_loaded("flow_php")) die("skip flow_php extension not loaded"); ?>
--FILE--
<?php
require __DIR__ . '/bootstrap.php';

use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Column\RustBackend;

use function Flow\ETL\DSL\map_schema;
use function Flow\Types\DSL\{type_map, type_string, type_time};

$definition = map_schema('m', type_map(type_string(), type_time()));

foreach ([new PhpBackend(), new RustBackend()] as $backend) {
    $builder = $backend->builder($definition);
    $builder->append([-1 => new DateInterval('PT1H'), 5 => new DateInterval('PT2H'), 'b' => new DateInterval('PT3H')]);
    var_dump(array_keys($builder->finish()->values()[0]));
}
?>
--EXPECT--
array(3) {
  [0]=>
  int(-1)
  [1]=>
  int(5)
  [2]=>
  string(1) "b"
}
array(3) {
  [0]=>
  int(-1)
  [1]=>
  int(5)
  [2]=>
  string(1) "b"
}
