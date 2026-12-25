<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Mother;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;

use function Flow\ClickHouse\DSL\clickhouse_client;

final class ClientMother
{
    public static function any(): Client
    {
        return self::on(new ScriptedTransport());
    }

    public static function on(ScriptedTransport $transport, TypesMap $typesMap = new TypesMap()): Client
    {
        return clickhouse_client($transport, $typesMap);
    }
}
