<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Profiler;

use Flow\ClickHouse\Client\Client;
use Psr\Container\ContainerInterface;
use SensitiveParameter;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\Profiler\Profiler;
use Throwable;
use Twig\Environment;

use function array_key_exists;

final readonly class ExplainQueryController
{
    public function __construct(
        private Environment $twig,
        private ContainerInterface $clients,
        private Profiler $profiler,
    ) {}

    public function explainAction(#[SensitiveParameter] string $token, string $connection, int $query): Response
    {
        $this->profiler->disable();

        $collector = $this->profiler->loadProfile($token)?->getCollectors()['flow_clickhouse'] ?? null;

        if (!$collector instanceof FlowClickHouseDataCollector) {
            return $this->error('This query does not exist.');
        }

        $queries = $collector->getQueries();

        if (!array_key_exists($connection, $queries) || !array_key_exists($query, $queries[$connection])) {
            return $this->error('This query does not exist.');
        }

        $row = $queries[$connection][$query];

        if (!$row['explainable'] || !$this->clients->has($connection)) {
            return $this->error('This query cannot be explained.');
        }

        // @mago-expect analysis:mixed-assignment
        $client = $this->clients->get($connection);

        if (!$client instanceof Client) {
            return $this->error('This query cannot be explained.');
        }

        try {
            return new Response($this->twig->render('@FlowClickHouse/Collector/explain.html.twig', [
                'plan' => $client->explain($row['statement'], $row['parameters']),
            ]));
        } catch (Throwable $e) {
            return $this->error('An error occurred while explaining the query: ' . $e->getMessage());
        }
    }

    private function error(string $message): Response
    {
        return new Response($this->twig->render('@FlowClickHouse/Collector/explain.html.twig', [
            'error' => $message,
        ]));
    }
}
