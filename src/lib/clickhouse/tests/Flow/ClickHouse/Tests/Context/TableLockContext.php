<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Context;

use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Migrations\Lock\TableMigrationLock;
use Flow\ClickHouse\Sql\StringLiteral;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;

use function array_column;
use function array_last;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function strlen;
use function strpos;
use function substr;

final readonly class TableLockContext
{
    public TableMigrationLock $lock;

    public ScriptedTransport $transport;

    public function __construct()
    {
        $this->transport = new ScriptedTransport();
        $this->lock = new TableMigrationLock(clickhouse_client($this->transport));
    }

    /**
     * @return string the comment of the lock table that the lock created
     */
    public function acquired(): string
    {
        $this->willFindHosts(1);
        $this->transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));
        $this->lock->acquire('shop.flow_migrations');
        $create = (string) array_last($this->statements());

        return StringLiteral::textOf(substr($create, (int) strpos($create, ' COMMENT ') + strlen(' COMMENT ')));
    }

    /**
     * @return list<string>
     */
    public function statements(): array
    {
        return array_column($this->transport->queries, 'sql');
    }

    public function willFindComment(?string $comment): void
    {
        $this->transport->willStream(
            [['name' => 'comment', 'type' => 'String']],
            $comment === null ? [] : [['comment' => $comment]],
        );
    }

    public function willFindEngine(string $engine): void
    {
        $this->transport->willStream([['name' => 'engine', 'type' => 'String']], [['engine' => $engine]]);
    }

    public function willFindHosts(int $hosts): void
    {
        $this->transport->willStream([['name' => 'hosts', 'type' => 'UInt64']], [['hosts' => (string) $hosts]]);
    }

    public function willRefuse(int $code): QueryException
    {
        $error = QueryException::refused(500, 'Code: ' . $code . '. DB::Exception: Message.', 'CREATE TABLE', null);
        $this->transport->willRefuse($error);

        return $error;
    }
}
