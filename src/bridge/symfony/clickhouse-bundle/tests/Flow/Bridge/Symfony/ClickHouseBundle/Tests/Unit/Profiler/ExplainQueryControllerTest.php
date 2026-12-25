<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\Profiler;

use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\ExplainQueryController;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\FlowClickHouseDataCollector;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\QueryRecorder;
use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\RecordedQuery;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use stdClass;
use Symfony\Component\DependencyInjection\ServiceLocator;
use Symfony\Component\HttpKernel\Profiler\Profile;
use Symfony\Component\HttpKernel\Profiler\Profiler;
use Twig\Environment;
use Twig\Loader\FilesystemLoader;

use function Flow\ClickHouse\DSL\clickhouse_client;

final class ExplainQueryControllerTest extends TestCase
{
    protected FlowClickHouseDataCollector $collector;

    protected Profiler $profiler;

    protected QueryRecorder $recorder;

    protected ScriptedTransport $transport;

    protected Environment $twig;

    protected function setUp(): void
    {
        $this->recorder = new QueryRecorder();
        $this->collector = new FlowClickHouseDataCollector($this->recorder);
        $this->transport = new ScriptedTransport();

        $profile = new Profile('tok');
        $profile->addCollector($this->collector);

        $this->profiler = $this->createStub(Profiler::class);
        $this->profiler->method('loadProfile')->willReturn($profile);

        $loader = new FilesystemLoader();
        $loader->addPath(
            __DIR__ . '/../../../../../../../../src/Flow/Bridge/Symfony/ClickHouseBundle/Resources/views',
            'FlowClickHouse',
        );
        $this->twig = new Environment($loader);
    }

    public function test_renders_the_plan_and_sends_the_parameters_with_their_names(): void
    {
        $this->recorder->add(
            new RecordedQuery('SELECT * FROM users WHERE id = {id:UInt64}', ['id' => 7], 1.0, 1, false, null),
        );
        $this->collector->lateCollect();
        $this->transport->willStream([['name' => 'explain', 'type' => 'String']], [[
            'explain' => '[{"Plan":{"Node Type":"Expression"}}]',
        ]]);

        $response = new ExplainQueryController(
            $this->twig,
            new ServiceLocator(['default' => fn(): Client => clickhouse_client($this->transport)]),
            $this->profiler,
        )->explainAction('tok', 'default', 0);

        static::assertSame(200, $response->getStatusCode());
        static::assertStringContainsString('<div class="flow-ch-explain">', (string) $response->getContent());
        static::assertStringContainsString('<strong>Expression</strong>', (string) $response->getContent());
        static::assertSame(
            [[
                'sql' => 'EXPLAIN json = 1, indexes = 1 SELECT * FROM users WHERE id = {id:UInt64}',
                'parameters' => ['id' => 7],
            ]],
            $this->transport->queries,
        );
    }

    public function test_returns_message_when_profile_missing(): void
    {
        $profiler = $this->createStub(Profiler::class);
        $profiler->method('loadProfile')->willReturn(null);

        static::assertStringContainsString(
            '<p class="text-small status-error">This query does not exist.</p>',
            (string) new ExplainQueryController($this->twig, new ServiceLocator([]), $profiler)
                ->explainAction('tok', 'default', 0)
                ->getContent(),
        );
    }

    public function test_returns_message_when_collector_absent(): void
    {
        $profiler = $this->createStub(Profiler::class);
        $profiler->method('loadProfile')->willReturn(new Profile('tok'));

        static::assertStringContainsString(
            '<p class="text-small status-error">This query does not exist.</p>',
            (string) new ExplainQueryController($this->twig, new ServiceLocator([]), $profiler)
                ->explainAction('tok', 'default', 0)
                ->getContent(),
        );
    }

    public function test_returns_message_when_query_index_unknown(): void
    {
        $this->recorder->add(new RecordedQuery('SELECT 1', [], 1.0, 1, false, null));
        $this->collector->lateCollect();

        static::assertStringContainsString(
            '<p class="text-small status-error">This query does not exist.</p>',
            (string) new ExplainQueryController(
                $this->twig,
                new ServiceLocator(['default' => fn(): Client => clickhouse_client($this->transport)]),
                $this->profiler,
            )
                ->explainAction('tok', 'default', 99)
                ->getContent(),
        );
    }

    public function test_returns_message_when_query_is_not_explainable(): void
    {
        $this->recorder->add(new RecordedQuery('SHOW TABLES', [], 1.0, 1, false, null));
        $this->collector->lateCollect();

        static::assertStringContainsString(
            '<p class="text-small status-error">This query cannot be explained.</p>',
            (string) new ExplainQueryController(
                $this->twig,
                new ServiceLocator(['default' => fn(): Client => clickhouse_client($this->transport)]),
                $this->profiler,
            )
                ->explainAction('tok', 'default', 0)
                ->getContent(),
        );
        static::assertSame([], $this->transport->queries);
    }

    public function test_returns_message_when_the_service_of_the_connection_is_not_a_client(): void
    {
        $this->recorder->add(new RecordedQuery('SELECT 1', [], 1.0, 1, false, null));
        $this->collector->lateCollect();

        static::assertStringContainsString(
            '<p class="text-small status-error">This query cannot be explained.</p>',
            (string) new ExplainQueryController(
                $this->twig,
                new ServiceLocator(['default' => static fn(): stdClass => new stdClass()]),
                $this->profiler,
            )
                ->explainAction('tok', 'default', 0)
                ->getContent(),
        );
    }

    public function test_returns_message_when_connection_has_no_client(): void
    {
        $this->recorder->add(new RecordedQuery('SELECT 1', [], 1.0, 1, false, null));
        $this->collector->lateCollect();

        static::assertStringContainsString(
            '<p class="text-small status-error">This query cannot be explained.</p>',
            (string) new ExplainQueryController($this->twig, new ServiceLocator([]), $this->profiler)
                ->explainAction('tok', 'default', 0)
                ->getContent(),
        );
    }

    public function test_returns_message_when_explain_fails(): void
    {
        $this->recorder->add(new RecordedQuery('SELECT 1', [], 1.0, 1, false, null));
        $this->collector->lateCollect();
        $this->transport->willRefuse(new RuntimeException('boom'));

        static::assertStringContainsString(
            '<p class="text-small status-error">An error occurred while explaining the query: boom</p>',
            (string) new ExplainQueryController(
                $this->twig,
                new ServiceLocator(['default' => fn(): Client => clickhouse_client($this->transport)]),
                $this->profiler,
            )
                ->explainAction('tok', 'default', 0)
                ->getContent(),
        );
    }

    public function test_the_text_of_a_failed_explain_is_escaped(): void
    {
        $this->recorder->add(new RecordedQuery("SELECT '<img src=x onerror=alert(1)>' AS a", [], 1.0, 1, false, null));
        $this->collector->lateCollect();
        $this->transport->willRefuse(QueryException::cannotConnect(
            'http://127.0.0.1:1',
            7,
            "EXPLAIN json = 1, indexes = 1 SELECT '<img src=x onerror=alert(1)>' AS a",
        ));

        $body = (string) new ExplainQueryController(
            $this->twig,
            new ServiceLocator(['default' => fn(): Client => clickhouse_client($this->transport)]),
            $this->profiler,
        )
            ->explainAction('tok', 'default', 0)
            ->getContent();

        static::assertStringContainsString('<div class="flow-ch-explain">', $body);
        static::assertStringContainsString('SELECT &#039;&lt;img src=x onerror=alert(1)&gt;&#039; AS a', $body);
        static::assertStringNotContainsString('<img', $body);
    }
}
