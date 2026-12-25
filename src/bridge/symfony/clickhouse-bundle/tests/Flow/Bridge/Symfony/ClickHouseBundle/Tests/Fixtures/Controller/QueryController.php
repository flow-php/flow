<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Fixtures\Controller;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Exception\QueryException;
use Symfony\Component\HttpFoundation\Response;

use function count;
use function iterator_count;
use function sprintf;

final readonly class QueryController
{
    public function __construct(
        private Client $client,
        private string $table,
    ) {}

    public function run(): Response
    {
        return new Response(sprintf(
            '%d read, %d streamed, %d written',
            count($this->client->fetchAll('SELECT number FROM numbers(3) WHERE number < {max:UInt64}', ['max' => 2])),
            iterator_count($this->client->stream('SELECT number FROM numbers(3)')),
            $this->client->insert($this->table, ['id'], [[1], [2], [3], [4]])->writtenRows,
        ));
    }

    public function runAll(): Response
    {
        try {
            $this->client->fetchAll('SELECT missing_column');
        } catch (QueryException $e) {
            return new Response((string) $this->run()->getContent() . ', 1 failed: ' . $e->getMessage());
        }

        return $this->run();
    }

    public function runOne(): Response
    {
        return new Response((string) count($this->client->fetchAll('SELECT 1 AS one')));
    }

    public function runFailing(): Response
    {
        return new Response((string) count($this->client->fetchAll('SELECT missing_column')));
    }
}
