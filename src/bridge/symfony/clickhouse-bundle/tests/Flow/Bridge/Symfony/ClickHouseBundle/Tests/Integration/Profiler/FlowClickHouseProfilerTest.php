<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Profiler;

use Flow\Bridge\Symfony\ClickHouseBundle\Profiler\FlowClickHouseDataCollector;
use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\SymfonyContext;
use Flow\ClickHouse\Client\Client;
use PHPUnit\Framework\TestCase;
use Symfony\Component\HttpKernel\Profiler\Profiler;

use function array_column;
use function bin2hex;
use function Flow\Types\DSL\type_instance_of;
use function random_bytes;
use function restore_exception_handler;

final class FlowClickHouseProfilerTest extends TestCase
{
    protected SymfonyContext $context;

    protected Client $server;

    protected string $table;

    protected function setUp(): void
    {
        $this->context = new SymfonyContext();
        $this->server = $this->context->server();
        $this->table = 'flow_profiler_' . bin2hex(random_bytes(4));
        $this->server->execute("CREATE TABLE {$this->table} (id UInt64) ENGINE = Memory");
        $this->context->bootWithProfiler($this->table);
    }

    protected function tearDown(): void
    {
        $this->context->shutdown();
        $this->server->execute("DROP TABLE IF EXISTS {$this->table}");
        restore_exception_handler();
    }

    public function test_a_request_records_a_read_a_stream_and_an_insert(): void
    {
        $response = $this->context->handle('/query');

        $collector = type_instance_of(FlowClickHouseDataCollector::class)->assert(
            $this->context
                ->service('test.profiler', Profiler::class)
                ->loadProfile((string) $response->headers->get('X-Debug-Token'))
                ?->getCollector('flow_clickhouse'),
        );

        static::assertSame('2 read, 3 streamed, 4 written', $response->getContent());
        static::assertSame(3, $collector->getQueryCount());
        static::assertSame(0, $collector->getFailedCount());
        static::assertSame(
            [
                'SELECT number FROM numbers(3) WHERE number < {max:UInt64}',
                'SELECT number FROM numbers(3)',
                "INSERT INTO `{$this->table}` (`id`)",
            ],
            array_column($collector->getQueries()['default'], 'statement'),
        );
        static::assertSame([2, 3, 4], array_column($collector->getQueries()['default'], 'returnedRows'));
        static::assertSame(['max' => 2], $collector->getQueries()['default'][0]['parameters']);
        static::assertStringContainsString(
            'QueryController.php:',
            (string) $collector->getQueries()['default'][0]['caller'],
        );
    }

    public function test_a_failed_query_is_recorded_and_the_request_fails(): void
    {
        $response = $this->context->handle('/failing-query');

        $collector = type_instance_of(FlowClickHouseDataCollector::class)->assert(
            $this->context
                ->service('test.profiler', Profiler::class)
                ->loadProfile((string) $response->headers->get('X-Debug-Token'))
                ?->getCollector('flow_clickhouse'),
        );

        static::assertSame(500, $response->getStatusCode());
        static::assertSame(1, $collector->getFailedCount());
        static::assertTrue($collector->getQueries()['default'][0]['failed']);
        static::assertStringContainsString('missing_column', (string) $collector->getQueries()['default'][0]['error']);
    }

    public function test_panel_renders_the_statement_the_parameter_and_the_caller(): void
    {
        $panel = $this->context->handle(
            '/_profiler/'
            . (string) $this->context->handle('/query')->headers->get('X-Debug-Token')
            . '?panel=flow_clickhouse',
        );
        $html = (string) $panel->getContent();

        static::assertSame(200, $panel->getStatusCode());
        static::assertStringContainsString('Flow ClickHouse', $html);
        static::assertStringContainsString(
            '<path fill="currentColor" d="M21.333 10H24v4h-2.667ZM16 1.335h2.667',
            $html,
        );
        static::assertStringContainsString('SELECT number FROM numbers(3) WHERE number &lt; {max:UInt64}', $html);
        static::assertStringContainsString('<th>max</th>', $html);
        static::assertStringContainsString('QueryController.php:', $html);
        static::assertStringContainsString('Explain query', $html);
    }

    public function test_explain_page_renders_the_plan_of_a_select_with_a_parameter(): void
    {
        $explain = $this->context->handle(
            '/_profiler/'
            . (string) $this->context->handle('/query')->headers->get('X-Debug-Token')
            . '?panel=flow_clickhouse&page=explain&connection=default&query=0',
        );
        $html = (string) $explain->getContent();

        static::assertSame(200, $explain->getStatusCode());
        static::assertStringContainsString('flow-ch-explain', $html);
        static::assertStringContainsString('<h2>Flow ClickHouse Explain</h2>', $html);
        static::assertStringContainsString('SELECT number FROM numbers(3) WHERE number &lt; {max:UInt64}', $html);
        static::assertMatchesRegularExpression(
            '~<a href="[^"]*\?panel=flow_clickhouse">Back to the queries</a>~',
            $html,
        );
        static::assertStringContainsString('ReadFromSystemNumbers', $html);
        static::assertStringContainsString('WHERE', $html);
    }

    public function test_explain_page_refuses_an_unknown_query(): void
    {
        static::assertStringContainsString(
            'This query does not exist.',
            (string) $this->context
                ->handle(
                    '/_profiler/'
                    . (string) $this->context->handle('/query')->headers->get('X-Debug-Token')
                    . '?panel=flow_clickhouse&page=explain&connection=default&query=99',
                )
                ->getContent(),
        );
    }
}
