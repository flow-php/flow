<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Unit;

use Flow\Documentation\Manifest;
use PHPUnit\Framework\TestCase;

final class ManifestTest extends TestCase
{
    public function test_package_carries_its_api_root(): void
    {
        static::assertSame(
            '/documentation/api/package/flow-php/etl/',
            Manifest::fromJson(
                '{"packages": [{"name": "flow-php/etl", "path": "src/core/etl", "type": "core", "links": {"api": "/documentation/api/package/flow-php/etl/"}}]}',
            )->packages[0]->apiRoot,
        );
    }

    public function test_package_without_api_link_has_no_api_root(): void
    {
        static::assertNull(Manifest::fromJson(
            '{"packages": [{"name": "flow-php/dremel", "path": "src/lib/dremel", "type": "lib", "links": {"documentation": "/documentation/components/libs/dremel"}}]}',
        )->packages[0]->apiRoot);
    }

    public function test_package_of_a_path_is_the_package_with_an_api_root_holding_its_source(): void
    {
        $manifest = Manifest::fromJson(
            '{"packages": [{"name": "flow-php/dremel", "path": "src/lib/dremel", "type": "lib"}, {"name": "flow-php/etl", "path": "src/core/etl", "type": "core", "links": {"api": "/documentation/api/package/flow-php/etl/"}}]}',
        );

        static::assertSame('flow-php/etl', $manifest->packageOf('src/core/etl/src/Flow/ETL/DSL/functions.php'));
        static::assertNull($manifest->packageOf('src/lib/dremel/src/Flow/Dremel/Dremel.php'));
        static::assertNull($manifest->packageOf('src/core/etl/tests/Flow/ETL/Tests/Double.php'));
    }
}
