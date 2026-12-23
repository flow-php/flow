<?php

declare(strict_types=1);

use function Flow\ETL\Adapter\XML\from_xml;
use function Flow\ETL\DSL\{data_frame, ref, to_output};

require __DIR__ . '/vendor/autoload.php';

data_frame()
    ->read(
        from_xml(__DIR__ . '/data/orders.xml')
            ->withXMLNodePath('rows/row')
    )
    ->withColumn('order', ref('node')->xpathUnpack(['id' => 'order_id', 'created_at' => 'created_at', 'discount' => 'discount']))
    ->drop('node')
    ->limit(3)
    ->collect()
    ->write(to_output(truncate: false))
    ->run();
