<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Flow\Website\Kernel;
use Flow\Website\Playwright\BinarySafeResponseConverter;
use Playwright\Dialog\DialogInterface;
use Playwright\Network\RouteInterface;
use Playwright\Page\PageInterface;
use Playwright\Symfony\Client\BrowserRegistry;
use Playwright\Symfony\Client\BrowserSessionInterface;
use Playwright\Symfony\Client\Interception\AssetServer;
use Playwright\Symfony\Client\PlaywrightKernelClient;
use Playwright\Symfony\Client\RequestConverter;
use Symfony\Bundle\FrameworkBundle\Test\KernelTestCase;
use Symfony\Component\AssetMapper\AssetMapperInterface;
use Zenstruck\Browser\PlaywrightBrowser;
use Zenstruck\Browser\Test\BrowserExtension;

use function array_filter;
use function array_key_exists;
use function array_map;
use function array_values;
use function file_put_contents;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function in_array;
use function is_string;
use function json_encode;
use function parse_str;
use function parse_url;
use function sprintf;
use function sys_get_temp_dir;
use function unlink;

abstract class EndToEndTestCase extends KernelTestCase
{
    private const string FAKE_PAGEFIND = <<<'JS'
        const KINDS = ['DSL', 'Docs', 'Guides', 'Examples', 'Blog'];
        export const options = async () => {};
        export const init = async () => {};
        export const filters = async () => ({});
        export const search = async (term, { filters: { kind } = {} } = {}) => {
            const all = window.__pagefindResults[term.toLowerCase()] ?? [];
            const counts = Object.fromEntries(KINDS.map((name) => [name, all.filter((row) => row.kind === name).length]));
            const results = (kind ? all.filter((row) => row.kind === kind) : all).map((row) => ({
                id: row.url,
                data: async () => ({ url: row.url, excerpt: row.excerpt ?? row.title, meta: { title: row.title }, filters: { kind: [row.kind], ...(row.component ? { component: [row.component] } : {}) } }),
            }));

            return { results, unfilteredResultCount: all.length, filters: { kind: counts }, totalFilters: { kind: counts } };
        };
        JS;

    /** @var list<string> */
    private array $tempFiles = [];

    // Held statically: a per-instance registry launched a browser for every test.
    private static ?BrowserRegistry $registry = null;

    private ?BrowserSessionInterface $session = null;

    public static function tearDownAfterClass(): void
    {
        self::$registry?->close();
        self::$registry = null;

        parent::tearDownAfterClass();
    }

    protected function tearDown(): void
    {
        foreach ($this->tempFiles as $file) {
            @unlink($file);
        }

        $this->tempFiles = [];

        if (self::$registry !== null && $this->session !== null) {
            self::$registry->closeSession($this->session);
        }

        $this->session = null;

        parent::tearDown();
    }

    /**
     * Built by hand: HasBrowser hard-codes ResponseConverter, so binary assets would arrive base64-encoded.
     */
    protected function playwrightBrowser(): PlaywrightBrowser
    {
        $kernel = self::bootKernel();
        $container = $kernel->getContainer();
        self::$registry ??= BrowserRegistry::fromEnvironment();
        $this->session ??= self::$registry->createSession();

        $hosts = type_list(type_string())->assert($container->getParameter('playwright.intercepted_hosts'));
        $baseUrl = $container->getParameter('playwright.base_url');
        $assets = $container->has(AssetServer::class)
            ? type_instance_of(AssetServer::class)->assert($container->get(AssetServer::class))
            : null;

        $browser = new PlaywrightBrowser(
            new PlaywrightKernelClient(
                $this->session,
                $kernel,
                new RequestConverter(),
                new BinarySafeResponseConverter(),
                [],
                $hosts,
                null,
                $assets,
                is_string($baseUrl) && $baseUrl !== '' ? $baseUrl : 'http://127.0.0.1',
            ),
        );

        BrowserExtension::registerBrowser($browser);

        return $browser;
    }

    protected function acceptDialogs(PageInterface $page): void
    {
        // Playwright dialogs are event-driven and auto-dismissed when unhandled, so the handler has
        // to be registered before the click that opens one - unlike Panther's post-hoc switchTo().
        $page->events()->onDialog(static fn(DialogInterface $dialog): mixed => $dialog->accept());
    }

    /**
     * @return list<array{name: string, properties: null|array<array-key, mixed>}>
     */
    protected function capturedEvents(PlaywrightBrowser $browser): array
    {
        return type_list(type_structure([
            'name' => type_string(),
            'properties' => type_optional(type_map(type_string(), type_mixed())),
        ]))
            ->assert($this->pageOf($browser)->evaluate('() => window.__posthogCalls'));
    }

    /**
     * @return list<array{name: string, properties: null|array<array-key, mixed>}>
     */
    protected function capturedEventsNamed(PlaywrightBrowser $browser, string ...$names): array
    {
        return array_values(array_filter($this->capturedEvents($browser), static fn(array $event): bool => in_array(
            $event['name'],
            $names,
            strict: true,
        )));
    }

    /**
     * @return list<array{name: string, properties: null|array<array-key, mixed>}>
     */
    protected function capturedEventsWithoutDurations(PlaywrightBrowser $browser, int $count): array
    {
        $this->pageOf($browser)->waitForFunction(sprintf('() => window.__posthogCalls.length >= %d', $count));

        return array_map(static function (array $event): array {
            if ($event['properties'] === null || !array_key_exists('duration_ms', $event['properties'])) {
                return $event;
            }

            static::assertGreaterThanOrEqual(0, type_integer()->assert($event['properties']['duration_ms']));
            unset($event['properties']['duration_ms']);

            return $event;
        }, $this->capturedEvents($browser));
    }

    protected function clearLocalStorage(PageInterface $page): void
    {
        $page->evaluate(
            '() => window.Stimulus.getControllerForElementAndIdentifier(document.getElementById("playground"), "playground-storage").clearCode()',
        );
    }

    protected function createTempFile(string $filename, string $content): string
    {
        $path = sys_get_temp_dir() . '/' . $filename;
        file_put_contents($path, $content);
        $this->tempFiles[] = $path;

        return $path;
    }

    /**
     * @param array<string, list<array{kind: string, url: string, title: string, excerpt?: string, component?: string}>> $resultsByTerm
     * @param list<array{kind: string, name: string, owner?: string, namespace: string, parameters?: list<array{name: string, type: string}>, returns?: list<string>, url: string}> $symbols
     */
    protected function fakePagefind(PlaywrightBrowser $browser, array $resultsByTerm, array $symbols = []): void
    {
        $page = $this->pageOf($browser);
        $page->route('**/codemirror/completions/flow-symbols*.js', static fn(RouteInterface $route) => $route->fulfill([
            'status' => 200,
            'contentType' => 'text/javascript',
            'body' => sprintf('export const symbols = %s;', json_encode($symbols)),
        ]));
        $page->evaluate(sprintf('() => { window.__pagefindResults = %s; }', json_encode($resultsByTerm)));
        // Registered after visit(): the kernel client routes every request, and the newest route wins.
        $page->route('**/pagefind/pagefind.js', static fn(RouteInterface $route) => $route->fulfill([
            'status' => 200,
            'contentType' => 'text/javascript',
            'body' => self::FAKE_PAGEFIND,
        ]));
    }

    protected function failSymbols(PlaywrightBrowser $browser): void
    {
        $this->pageOf(
            $browser,
        )->route('**/codemirror/completions/flow-symbols*.js', static fn(RouteInterface $route) => $route->fulfill([
            'status' => 500,
            'body' => '',
        ]));
    }

    protected function failPagefind(PlaywrightBrowser $browser): void
    {
        $this->pageOf($browser)->route('**/pagefind/pagefind.js', static fn(RouteInterface $route) => $route->fulfill([
            'status' => 500,
            'body' => '',
        ]));
    }

    protected function getPlaygroundCode(PageInterface $page): string
    {
        return type_string()->assert($page->evaluate(
            '() => { const textarea = document.getElementById("code-editor");
             return window.Stimulus.getControllerForElementAndIdentifier(textarea, "code-editor").getCode(); }',
        ));
    }

    protected function openPlayground(string $path): PlaywrightBrowser
    {
        $browser = $this->playwrightBrowser()->visit($path);

        $this->waitForWasmReady($this->pageOf($browser));

        return $browser;
    }

    /**
     * Not zenstruck's attachFile(): that resolves the field through Mink's named-field finder
     * (id, name, label or value), and this input is hidden and addressed by a data attribute.
     *
     * @param list<string> $files
     */
    protected function upload(PageInterface $page, string $selector, array $files): void
    {
        $page->setInputFiles($selector, $files);
    }

    /**
     * @param list<array{kind: string, name: string, owner?: string, namespace: string}> $symbols
     *
     * @return list<string>
     */
    protected function rankSymbols(PlaywrightBrowser $browser, string $query, array $symbols, int $limit): array
    {
        return type_list(type_string())
            ->assert($this->pageOf($browser)->evaluate(
                'async ([module, query, symbols, limit]) => (await import(module)).rankSymbols(query, symbols, limit).map((symbol) => `${symbol.owner ? `${symbol.owner}::` : ""}${symbol.name} ${symbol.namespace}`)',
                [
                    type_instance_of(AssetMapperInterface::class)
                        ->assert(static::getContainer()->get(AssetMapperInterface::class))
                        ->getPublicPath('search/symbol_scorer.js'),
                    $query,
                    $symbols,
                    $limit,
                ],
            ));
    }

    /**
     * @return array<array-key, mixed>
     */
    protected function checkoutSource(PageInterface $page): array
    {
        $link = 'document.querySelector(\'main a[data-controller~="work-shop-checkout"]\')';
        $page->waitForFunction(sprintf(
            '() => window.Stimulus?.getControllerForElementAndIdentifier(%s, "work-shop-checkout")',
            $link,
        ));
        $source = [];
        parse_str(
            (string) parse_url(type_string()->assert($page->evaluate(sprintf('() => %s.href', $link))), PHP_URL_QUERY),
            $source,
        );

        return $source;
    }

    protected function pageOf(PlaywrightBrowser $browser): PageInterface
    {
        $page = $browser->client()->getPage();

        self::assertNotNull($page, 'the browser has no open page');

        return $page;
    }

    protected function recordPostHog(PlaywrightBrowser $browser): void
    {
        $this->pageOf($browser)->addInitScript(
            'window.__posthogCalls = []; window.posthog = { capture: (name, properties) => window.__posthogCalls.push({ name, properties: properties ?? null }) };',
        );
    }

    protected function setPlaygroundCode(PageInterface $page, string $code): void
    {
        $page->evaluate(sprintf('() => { const textarea = document.getElementById("code-editor");
             window.Stimulus.getControllerForElementAndIdentifier(textarea, "code-editor").setCode(%s);
             const playground = document.getElementById("playground");
             const storage = window.Stimulus.getControllerForElementAndIdentifier(playground, "playground-storage");
             if (storage) {
                 localStorage.setItem(storage.storageKeyValue || "flow-playground-code", %s);
             } }', json_encode($code), json_encode($code)));
    }

    protected function waitForWasmReady(PageInterface $page): void
    {
        $page->waitForFunction('() => { const playground = document.getElementById("playground");
             if (!playground || !window.Stimulus) { return false; }
             const wasm = window.Stimulus.getControllerForElementAndIdentifier(playground, "wasm");
             return Boolean(wasm) && wasm.isLoaded() && wasm.areResourcesLoaded(); }');
    }

    protected static function getKernelClass(): string
    {
        return Kernel::class;
    }
}
