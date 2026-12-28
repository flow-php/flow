--TEST--
an integer key of a text key map and the column "-1" are read by array_to_rows(), from_array() and from_json() as the PHP path reads them
--SKIPIF--
<?php if (!extension_loaded("flow_php")) die("skip flow_php extension not loaded"); ?>
--FILE--
<?php
require __DIR__ . '/bootstrap.php';

use Flow\ETL\Values\Column\{PhpBackend, RustBackend};

use function Flow\ETL\Adapter\JSON\from_json;
use function Flow\ETL\DSL\{array_to_rows, config_builder, data_frame, from_array, int_schema, map_schema, schema};
use function Flow\Types\DSL\{type_list, type_map, type_string};

$check = static function (string $label, array $expected, array $actual): void {
    echo $label, ': ', $expected === $actual ? 'identical' : var_export($actual, true), "\n";
};
$text = type_map(type_string(), type_string());
$cases = [
    'map' => [
        schema(map_schema('m', $text)),
        [['m' => [1 => 'x', 'b' => 'y']], ['m' => [-1 => 'x', PHP_INT_MIN => 'y', PHP_INT_MAX => 'z']], ['m' => []]],
        '[{"m":{"1":"x","b":"y"}},{"m":{"-1":"x","-9223372036854775808":"y","9223372036854775807":"z"}},{"m":{}}]',
    ],
    'nested map' => [
        schema(map_schema('m', type_map(type_string(), type_list($text)))),
        [['m' => ['a' => [[1 => 'x'], [-1 => 'y']]]]],
        '[{"m":{"a":[{"1":"x"},{"-1":"y"}]}}]',
    ],
    'column "-1"' => [
        schema(int_schema('-1'), int_schema('m')),
        [['-1' => 5, 'm' => 1], ['-1' => 6, 'm' => 2]],
        '[{"-1":5,"m":1},{"-1":6,"m":2}]',
    ],
];
$file = tempnam(sys_get_temp_dir(), 'flow_json_');

foreach ([PhpBackend::class, RustBackend::class] as $class) {
    $backend = new $class();
    $frame = static fn() => data_frame(config_builder()->backend($backend));
    echo $class, "\n";

    foreach ($cases as $label => [$given, $data, $json]) {
        file_put_contents($file, $json);
        $check("array_to_rows() {$label}", $data, array_to_rows($data, $given, $backend)->toArray());
        $check("from_array() {$label}", $data, $frame()->read(from_array($data, $given))->fetch()->toArray());
        $check("from_json() {$label}", $data, $frame()->read(from_json($file)->withSchema($given))->fetch()->toArray());
    }

    file_put_contents($file, $cases['column "-1"'][2]);
    $check('from_json() inferred column "-1"', $cases['column "-1"'][1], $frame()->read(from_json($file))->fetch()->toArray());
}

unlink($file);
?>
--EXPECT--
Flow\ETL\Values\Column\PhpBackend
array_to_rows() map: identical
from_array() map: identical
from_json() map: identical
array_to_rows() nested map: identical
from_array() nested map: identical
from_json() nested map: identical
array_to_rows() column "-1": identical
from_array() column "-1": identical
from_json() column "-1": identical
from_json() inferred column "-1": identical
Flow\ETL\Values\Column\RustBackend
array_to_rows() map: identical
from_array() map: identical
from_json() map: identical
array_to_rows() nested map: identical
from_array() nested map: identical
from_json() nested map: identical
array_to_rows() column "-1": identical
from_array() column "-1": identical
from_json() column "-1": identical
from_json() inferred column "-1": identical
