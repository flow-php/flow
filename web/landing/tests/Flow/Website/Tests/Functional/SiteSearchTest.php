<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Playwright\Network\RouteInterface;

use function array_last;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;
use function sprintf;

final class SiteSearchTest extends EndToEndTestCase
{
    private const array RESULTS = [
        'parquet' => [
            [
                'kind' => 'Docs',
                'url' => '/documentation/components/libs/parquet/',
                'title' => 'Parquet',
                'excerpt' => 'Pure PHP <mark>Parquet</mark>.',
                'component' => 'Parquet',
            ],
            ['kind' => 'Docs', 'url' => '/documentation/quick-start/', 'title' => 'Quick start'],
            ['kind' => 'Docs', 'url' => '/documentation/components/extensions/arrow-ext/', 'title' => 'Arrow Ext'],
            [
                'kind' => 'Guides',
                'url' => '/guides/read-and-write-parquet-files-in-php/',
                'title' => 'Read and write Parquet files',
            ],
            [
                'kind' => 'Blog',
                'url' => '/blog/2026-07-23/performance-optimizations/',
                'title' => 'Performance optimizations',
            ],
        ],
    ];

    private const array FUNCTIONS = [
        [
            'kind' => 'fn',
            'name' => 'from_parquet',
            'namespace' => 'Flow\ETL\Adapter\Parquet',
            'parameters' => [['name' => 'path', 'type' => 'string']],
            'returns' => ['Flow\ETL\Adapter\Parquet\ParquetExtractor'],
            'url' => '/documentation/api/namespace/flow.etl.adapter.parquet/#function_from_parquet',
        ],
        [
            'kind' => 'fn',
            'name' => 'to_parquet',
            'namespace' => 'Flow\ETL\Adapter\Parquet',
            'parameters' => [['name' => 'path', 'type' => 'string']],
            'returns' => ['Flow\ETL\Adapter\Parquet\ParquetLoader'],
            'url' => '/documentation/api/namespace/flow.etl.adapter.parquet/#function_to_parquet',
        ],
        [
            'kind' => 'fn',
            'name' => 'parquet_query',
            'namespace' => 'Flow\Parquet\DSL',
            'parameters' => [],
            'returns' => ['Flow\Parquet\Query\Query'],
            'url' => '/documentation/api/namespace/flow.parquet.dsl/#function_parquet_query',
        ],
        [
            'kind' => 'fn',
            'name' => 'parquet_column',
            'namespace' => 'Flow\Parquet\DSL',
            'parameters' => [['name' => 'path', 'type' => 'string']],
            'returns' => ['Flow\Parquet\Query\ColumnRef'],
            'url' => '/documentation/api/namespace/flow.parquet.dsl/#function_parquet_column',
        ],
        [
            'kind' => 'fn',
            'name' => 'parquet_schema',
            'namespace' => 'Flow\Parquet\DSL',
            'parameters' => [],
            'returns' => ['Flow\Parquet\ParquetFile\Schema'],
            'url' => '/documentation/api/namespace/flow.parquet.dsl/#function_parquet_schema',
        ],
    ];

    private const array SYMBOLS = [
        self::FUNCTIONS[0],
        self::FUNCTIONS[1],
        [
            'kind' => 'class',
            'name' => 'ParquetLoader',
            'namespace' => 'Flow\ETL\Adapter\Parquet',
            'url' => '/documentation/api/type/flow.etl.adapter.parquet.parquetloader/',
        ],
        [
            'kind' => 'method',
            'name' => 'writeParquet',
            'owner' => 'DataFrame',
            'namespace' => 'Flow\ETL\API',
            'parameters' => [],
            'returns' => ['void'],
            'url' => '/documentation/api/type/flow.etl.api.dataframe/#method_writeparquet',
        ],
    ];

    private const string SYMBOL_ROWS = '() => [...document.querySelectorAll("#search-results [data-symbol-kind]")].map((row) => [row.dataset.symbolKind, row.querySelector("[data-title]").textContent, row.querySelector("[data-namespace]").textContent, row.querySelector("[data-where]").textContent])';

    private const string IS_OPEN = '() => document.querySelector("#search-modal:popover-open") !== null';

    private const string IS_CLOSED = '() => document.querySelector("#search-modal:popover-open") === null';

    private const string FOCUSED = '() => document.activeElement?.matches("#search-modal input[type=search]") === true';

    private const string HAS_RESULTS = '() => document.querySelectorAll("#search-results [data-result]").length > 0';

    private const string ROWS = '() => [...document.querySelectorAll("#search-results [data-row]")].map((row) => row.querySelector("[data-title]")?.textContent ?? row.textContent.trim())';

    private const string SELECTED = '() => document.querySelector("#search-results [aria-selected=true] [data-title]")?.textContent ?? null';

    private const string ACTIVE_SCOPE = '() => document.querySelector("#search-modal [role=tab][aria-selected=true]").dataset.scope';

    private const string MOD_K = '() => /Mac|iPhone|iPad/.test(navigator.platform) ? "Meta+k" : "Control+k"';

    private const string TYPE_INTO_INPUT = '() => { const input = document.querySelector("#search-modal input[type=search]"); input.value = %s; input.dispatchEvent(new Event("input", { bubbles: true })); }';

    private const string STAY_ON_PAGE = '() => document.addEventListener("click", (event) => event.preventDefault())';

    public function test_results_are_grouped_by_kind_with_caps_in_all_scope(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::FUNCTIONS);
        $page = $this->pageOf($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction(self::HAS_RESULTS);

        static::assertSame(
            ['DSL', 'Docs', 'Guides', 'Blog'],
            $page->evaluate(
                '() => [...document.querySelectorAll("#search-results .search-group [data-label]")].map((label) => label.textContent)',
            ),
        );
        static::assertSame(
            [
                'parquet_query() : Query',
                'parquet_column(string $path) : ColumnRef',
                'parquet_schema() : Schema',
                'to_parquet(string $path) : ParquetLoader',
                'Parquet',
                'Quick start',
                'Read and write Parquet files',
                'Performance optimizations',
            ],
            $page->evaluate(self::ROWS),
        );
        static::assertSame(
            ['DSL', 'DSL', 'DSL', 'DSL', 'Components / Libs', 'Docs', 'Guide', 'Jul 23, 2026'],
            $page->evaluate(
                '() => [...document.querySelectorAll("#search-results [data-where]")].map((where) => where.textContent)',
            ),
        );
        static::assertSame(
            ['Show all 5', 'Show all 3'],
            $page->evaluate(
                '() => [...document.querySelectorAll("#search-results [data-show-all]:not([hidden])")].map((button) => button.textContent)',
            ),
        );
        static::assertSame(
            '<mark>Parquet</mark>',
            $page->evaluate('() => document.querySelector("#search-results [data-excerpt] mark").outerHTML'),
        );
    }

    public function test_show_all_switches_to_the_scope(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::FUNCTIONS);
        $page = $this->pageOf($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction(self::HAS_RESULTS);
        $page->click('#search-results [data-show-all][data-scope="DSL"]');
        $page->waitForFunction('() => document.querySelectorAll("#search-results [data-result]").length === 5');

        static::assertSame('DSL', $page->evaluate(self::ACTIVE_SCOPE));
        static::assertSame(
            [
                'parquet_query() : Query',
                'parquet_column(string $path) : ColumnRef',
                'parquet_schema() : Schema',
                'to_parquet(string $path) : ParquetLoader',
                'from_parquet(string $path) : ParquetExtractor',
            ],
            $page->evaluate(self::ROWS),
        );
        static::assertSame(
            0,
            $page->evaluate('() => document.querySelectorAll("#search-results [data-show-all]:not([hidden])").length'),
        );
    }

    public function test_tab_moves_to_the_next_scope_and_counts_are_shown(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::FUNCTIONS);
        $page = $this->pageOf($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction(self::HAS_RESULTS);

        static::assertSame(
            [
                'All' => '10',
                'DSL' => '5',
                'API' => '0',
                'Docs' => '3',
                'Guides' => '1',
                'Examples' => '0',
                'Blog' => '1',
            ],
            $page->evaluate(
                '() => Object.fromEntries([...document.querySelectorAll("#search-modal [role=tab]")].map((tab) => [tab.dataset.scope, tab.querySelector("[data-count]").textContent]))',
            ),
        );
        static::assertSame(
            ['API', 'Examples'],
            $page->evaluate(
                '() => [...document.querySelectorAll("#search-modal [role=tab].is-empty")].map((tab) => tab.dataset.scope)',
            ),
        );

        $page->keyboard()->press('Tab');
        $page->waitForFunction('() => document.querySelectorAll("#search-results [data-result]").length === 5');
        static::assertSame('DSL', $page->evaluate(self::ACTIVE_SCOPE));

        $page->keyboard()->press('Shift+Tab');
        $page->waitForFunction('() => document.querySelectorAll("#search-results [data-result]").length === 8');
        static::assertSame('All', $page->evaluate(self::ACTIVE_SCOPE));
    }

    public function test_first_result_is_selected_and_enter_opens_it(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::FUNCTIONS);
        $page = $this->pageOf($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction(self::HAS_RESULTS);

        static::assertSame('parquet_query() : Query', $page->evaluate(self::SELECTED));

        $page->keyboard()->press('Enter');
        $page->waitForFunction(
            '() => location.pathname + location.hash === "/documentation/api/namespace/flow.parquet.dsl/#function_parquet_query"',
        );
    }

    public function test_arrow_keys_move_the_selection(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::FUNCTIONS);
        $page = $this->pageOf($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction(self::HAS_RESULTS);

        $page->keyboard()->press('ArrowDown');
        static::assertSame('parquet_column(string $path) : ColumnRef', $page->evaluate(self::SELECTED));

        $page->keyboard()->press('ArrowUp');
        $page->keyboard()->press('ArrowUp');
        static::assertSame('Performance optimizations', $page->evaluate(self::SELECTED));
    }

    public function test_escape_closes_the_modal(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $page = $this->pageOf($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->keyboard()->press('Escape');

        $page->waitForFunction(self::IS_CLOSED);
        static::assertSame(
            'parquet',
            $page->evaluate('() => document.querySelector("#search-modal input[type=search]").value'),
        );
    }

    public function test_slash_and_mod_k_open_the_modal_but_not_inside_an_input(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $page = $this->pageOf($browser);
        $modK = type_string()->assert($page->evaluate(self::MOD_K));

        $page->keyboard()->press('/');
        $page->waitForFunction(self::IS_OPEN);
        $page->keyboard()->press('Escape');
        $page->waitForFunction(self::IS_CLOSED);

        $page->keyboard()->press($modK);
        $page->waitForFunction(self::IS_OPEN);
        $page->keyboard()->press('Escape');
        $page->waitForFunction(self::IS_CLOSED);

        $page->evaluate(
            '() => { const input = document.createElement("input"); input.id = "outside"; document.body.prepend(input); input.focus(); }',
        );
        $page->keyboard()->press('/');
        $browser->wait(200);

        static::assertTrue($page->evaluate(self::IS_CLOSED));
        static::assertSame('/', $page->evaluate('() => document.getElementById("outside").value'));
    }

    public function test_recent_searches_are_stored_and_shown_on_the_empty_screen(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS);
        $page = $this->pageOf($browser);
        $page->evaluate(self::STAY_ON_PAGE);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction(self::HAS_RESULTS);
        $page->keyboard()->press('Enter');

        static::assertSame('["parquet"]', $page->evaluate('() => localStorage.getItem("flow-search-recent")'));

        $page->evaluate(sprintf(self::TYPE_INTO_INPUT, '""'));
        $page->waitForFunction('() => document.querySelector("#search-results [data-recent]") !== null');

        static::assertSame(
            ['parquet', 'Quick start', 'DSL reference', 'All guides'],
            $page->evaluate(
                '() => [...document.querySelectorAll("#search-results [data-row]")].map((row) => (row.querySelector("[data-term], .search-row-title")).textContent)',
            ),
        );
        static::assertSame(
            'Stored in this browser only',
            $page->evaluate(
                '() => document.querySelector("#search-modal [data-site-search-target=summary]").textContent',
            ),
        );
    }

    public function test_zero_results_show_the_issue_link_with_the_query(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS);
        $page = $this->pageOf($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('nothing');
        $page->waitForFunction('() => document.querySelector("#search-results .search-zero") !== null');

        static::assertSame(
            'No results for "nothing"',
            $page->evaluate('() => document.querySelector("#search-results .search-zero-title").textContent'),
        );
        static::assertSame(
            'https://github.com/flow-php/flow/issues/new?title=Search%3A%20no%20results%20for%20%22nothing%22',
            $page->evaluate('() => document.querySelector("#search-results [data-issue]").href'),
        );
        static::assertSame(
            7,
            $page->evaluate('() => document.querySelectorAll("#search-modal [role=tab].is-empty").length'),
        );
    }

    public function test_results_view_and_click_carry_scope_kind_and_zero_results(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::FUNCTIONS);
        $page = $this->pageOf($browser);
        $page->evaluate(self::STAY_ON_PAGE);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('nothing');
        $page->waitForFunction('() => document.querySelector("#search-results .search-zero") !== null');
        $page->keyboard()->press('Escape');
        $page->waitForFunction(self::IS_CLOSED);

        static::assertFalse($page->evaluate('() => document.activeElement?.matches("#search-modal input") === true'));

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->evaluate(sprintf(self::TYPE_INTO_INPUT, '"parquet"'));
        $page->waitForFunction(self::HAS_RESULTS);
        static::assertTrue($page->evaluate(self::IS_OPEN));
        $page->keyboard()->press('Tab');
        $page->waitForFunction('() => document.querySelectorAll("#search-results [data-result]").length === 5');
        $page->keyboard()->press('ArrowDown');
        $page->keyboard()->press('Enter');

        static::assertSame(
            [
                [
                    'name' => 'search:results_view',
                    'properties' => [
                        'search_query' => 'nothing',
                        'result_count' => 0,
                        'search_scope' => 'All',
                        'zero_results' => true,
                    ],
                ],
                [
                    'name' => 'search:results_view',
                    'properties' => [
                        'search_query' => 'parquet',
                        'result_count' => 5,
                        'search_scope' => 'DSL',
                        'zero_results' => false,
                    ],
                ],
                [
                    'name' => 'search:result_click',
                    'properties' => [
                        'search_query' => 'parquet',
                        'result_position' => 2,
                        'search_scope' => 'DSL',
                        'result_kind' => 'symbol',
                        'symbol_kind' => 'fn',
                    ],
                ],
            ],
            $this->capturedEventsNamed($browser, 'search:results_view', 'search:result_click'),
        );
    }

    public function test_open_reports_its_trigger(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit('/');
        $page = $this->pageOf($browser);
        $modK = type_string()->assert($page->evaluate(self::MOD_K));

        $page->keyboard()->press('/');
        $page->waitForFunction(self::IS_OPEN);
        $page->keyboard()->press('Escape');
        $page->waitForFunction(self::IS_CLOSED);
        $page->keyboard()->press($modK);
        $page->waitForFunction(self::IS_OPEN);
        $page->keyboard()->press('Escape');
        $page->waitForFunction(self::IS_CLOSED);
        $page->click('header button[data-search-trigger="button"]');
        $page->waitForFunction(self::IS_OPEN);
        $page->keyboard()->press('Escape');
        $page->waitForFunction(self::IS_CLOSED);
        $page->evaluate('() => document.getElementById("search-modal").showPopover()');
        $page->waitForFunction(self::IS_OPEN);

        static::assertSame(
            [
                ['name' => 'search:open', 'properties' => ['search_trigger' => 'slash']],
                ['name' => 'search:open', 'properties' => ['search_trigger' => 'shortcut']],
                ['name' => 'search:open', 'properties' => ['search_trigger' => 'button']],
                ['name' => 'search:open', 'properties' => ['search_trigger' => 'other']],
            ],
            $this->capturedEventsNamed($browser, 'search:open'),
        );
    }

    public function test_mobile_header_button_reports_its_trigger(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $page = $this->pageOf($browser);
        $page->setViewportSize(390, 844);
        $browser->visit('/');

        $page->click('header button[data-search-trigger="mobile_button"]');
        $page->waitForFunction(self::IS_OPEN);

        static::assertSame(
            [['name' => 'search:open', 'properties' => ['search_trigger' => 'mobile_button']]],
            $this->capturedEventsNamed($browser, 'search:open'),
        );
    }

    public function test_settled_queries_report_once_each_with_group_counts(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::FUNCTIONS);
        $page = $this->pageOf($browser);
        $page->evaluate(self::STAY_ON_PAGE);
        $queries = '() => window.__posthogCalls.filter((call) => call.name === "search:query").length';

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->evaluate(sprintf(self::TYPE_INTO_INPUT, '"parquet"'));
        $page->waitForFunction(sprintf('() => (%s)() === 1', $queries));
        $page->keyboard()->press('Tab');
        $page->waitForFunction('() => document.querySelectorAll("#search-results [data-result]").length === 5');
        $page->evaluate(sprintf(self::TYPE_INTO_INPUT, '"nothing"'));
        $page->waitForFunction('() => document.querySelector("#search-results .search-zero") !== null');
        $page->keyboard()->press('Escape');
        $page->waitForFunction(self::IS_CLOSED);

        static::assertSame(
            [
                [
                    'name' => 'search:query',
                    'properties' => [
                        'search_query' => 'parquet',
                        'search_scope' => 'All',
                        'result_count' => 10,
                        'result_count_dsl' => 5,
                        'result_count_api' => 0,
                        'result_count_docs' => 3,
                        'result_count_guides' => 1,
                        'result_count_examples' => 0,
                        'result_count_blog' => 1,
                        'query_index' => 1,
                    ],
                ],
                [
                    'name' => 'search:query',
                    'properties' => [
                        'search_query' => 'nothing',
                        'search_scope' => 'DSL',
                        'result_count' => 0,
                        'result_count_dsl' => 0,
                        'result_count_api' => 0,
                        'result_count_docs' => 0,
                        'result_count_guides' => 0,
                        'result_count_examples' => 0,
                        'result_count_blog' => 0,
                        'query_index' => 2,
                    ],
                ],
            ],
            $this->capturedEventsNamed($browser, 'search:query'),
        );
    }

    public function test_scope_change_reports_trigger_and_previous_scope(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::FUNCTIONS);
        $page = $this->pageOf($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->click('#search-modal [role=tab][data-scope="Docs"]');
        $page->keyboard()->type('parquet');
        $page->waitForFunction('() => document.querySelectorAll("#search-results [data-result]").length === 3');
        $page->click('#search-modal [role=tab][data-scope="All"]');
        $page->waitForFunction('() => document.querySelectorAll("#search-results [data-result]").length === 8');
        $page->click('#search-results [data-show-all][data-scope="DSL"]');
        $page->waitForFunction('() => document.querySelectorAll("#search-results [data-result]").length === 5');
        $page->keyboard()->press('Tab');
        $page->waitForFunction(sprintf('() => (%s)() === "API"', self::ACTIVE_SCOPE));

        static::assertSame(
            [
                [
                    'name' => 'search:scope_change',
                    'properties' => [
                        'search_scope' => 'All',
                        'previous_scope' => 'Docs',
                        'scope_trigger' => 'tab_click',
                        'search_query' => 'parquet',
                    ],
                ],
                [
                    'name' => 'search:scope_change',
                    'properties' => [
                        'search_scope' => 'DSL',
                        'previous_scope' => 'All',
                        'scope_trigger' => 'show_all',
                        'search_query' => 'parquet',
                    ],
                ],
                [
                    'name' => 'search:scope_change',
                    'properties' => [
                        'search_scope' => 'API',
                        'previous_scope' => 'DSL',
                        'scope_trigger' => 'keyboard',
                        'search_query' => 'parquet',
                    ],
                ],
            ],
            $this->capturedEventsNamed($browser, 'search:scope_change'),
        );
    }

    public function test_failed_bundle_load_keeps_the_modal_working(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->addInitScript(
            'window.__failures = []; window.addEventListener("unhandledrejection", (event) => window.__failures.push(String(event.reason))); window.addEventListener("error", (event) => window.__failures.push(event.message));',
        );
        $browser->visit('/');
        $this->failPagefind($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->waitForFunction('() => document.querySelector("#search-results .search-error") !== null');
        $page->keyboard()->type('parquet');
        $browser->wait(300);

        static::assertSame(
            'parquet',
            $page->evaluate('() => document.querySelector("#search-modal input[type=search]").value'),
        );
        static::assertSame(
            1,
            $page->evaluate('() => document.querySelectorAll("#search-results .search-error").length'),
        );
        static::assertSame([], $page->evaluate('() => window.__failures'));
    }

    public function test_mobile_header_button_opens_a_full_screen_modal(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->setViewportSize(390, 844);
        $browser->visit('/');

        $page->click('header button.h-10[popovertarget="search-modal"][aria-label="Search"]');
        $page->waitForFunction(self::IS_OPEN);

        static::assertSame(
            ['width' => 390, 'height' => 844, 'radius' => '0px', 'footer' => 'none', 'esc' => 'none'],
            $page->evaluate(
                '() => { const panel = document.querySelector("#search-modal .search-panel"); const box = panel.getBoundingClientRect(); return { width: Math.round(box.width), height: Math.round(box.height), radius: getComputedStyle(panel).borderTopLeftRadius, footer: getComputedStyle(document.querySelector("#search-modal .search-footer")).display, esc: getComputedStyle(document.querySelector("#search-modal .search-esc kbd")).display }; }',
            ),
        );

        static::assertTrue($page->evaluate(
            '() => { const box = document.querySelector("#search-modal button[aria-label=\\"Close search\\"]").getBoundingClientRect(); return box.width >= 40 && box.height >= 40; }',
        ));

        $page->click('#search-modal button[aria-label="Close search"]');
        $page->waitForFunction(self::IS_CLOSED);
    }

    public function test_symbol_rows_come_first_in_the_api_group(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::SYMBOLS);
        $page = $this->pageOf($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction('() => document.querySelector("#search-results [data-symbol-kind]") !== null');

        static::assertSame(
            [
                ['fn',     'to_parquet(string $path) : ParquetLoader',      'Flow\ETL\Adapter\Parquet', 'DSL'],
                ['fn',     'from_parquet(string $path) : ParquetExtractor', 'Flow\ETL\Adapter\Parquet', 'DSL'],
                ['class',  'ParquetLoader',                                 'Flow\ETL\Adapter\Parquet', 'API reference'],
                ['method', 'DataFrame::writeParquet() : void',              'Flow\ETL\API',             'API reference'],
            ],
            $page->evaluate(self::SYMBOL_ROWS),
        );
        static::assertSame(
            ['parquet', 'parquet', 'Parquet', 'Parquet'],
            $page->evaluate(
                '() => [...document.querySelectorAll("#search-results [data-symbol-kind] mark")].map((mark) => mark.textContent)',
            ),
        );
        static::assertSame(
            [
                'to_parquet(string $path) : ParquetLoader',
                'from_parquet(string $path) : ParquetExtractor',
                'ParquetLoader',
                'DataFrame::writeParquet() : void',
                'Parquet',
                'Quick start',
                'Read and write Parquet files',
                'Performance optimizations',
            ],
            $page->evaluate(self::ROWS),
        );
        static::assertSame(
            ['9', '2', '2'],
            $page->evaluate(
                '() => ["All", "DSL", "API"].map((scope) => document.querySelector(`#search-modal [role=tab][data-scope=${scope}] [data-count]`).textContent)',
            ),
        );
        static::assertSame(
            0,
            $page->evaluate(
                '() => document.querySelectorAll("#search-results [data-show-all][data-scope=DSL]").length',
            ),
        );
    }

    public function test_api_group_comes_first_when_only_api_symbols_match(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind(
            $browser,
            [
                'dataframe writeparquet' => [
                    ['kind' => 'Docs', 'url' => '/documentation/quick-start/', 'title' => 'Quick start'],
                ],
            ],
            self::SYMBOLS,
        );
        $page = $this->pageOf($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('DataFrame writeParquet');
        $page->waitForFunction('() => document.querySelector("#search-results [data-symbol-kind]") !== null');

        static::assertSame(['DataFrame::writeParquet() : void', 'Quick start'], $page->evaluate(self::ROWS));
        static::assertSame('DataFrame::writeParquet() : void', $page->evaluate(self::SELECTED));
    }

    public function test_pagefind_keeps_its_default_ranking(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS);
        $page = $this->pageOf($browser);
        $page->route('**/pagefind/pagefind.js', static fn(RouteInterface $route) => $route->fulfill([
            'status' => 200,
            'contentType' => 'text/javascript',
            'body' => 'export const options = async (options) => { window.__pagefindOptions = options; }; export const init = async () => {}; export const filters = async () => ({}); export const search = async () => ({ results: [], totalFilters: {} });',
        ]));

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction(
            '() => document.querySelector("#search-modal [data-site-search-target=summary]")?.textContent !== ""',
        );

        static::assertNull($page->evaluate('() => window.__pagefindOptions ?? null'));
    }

    public function test_symbol_index_loads_once_on_first_open(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::SYMBOLS);
        $page = $this->pageOf($browser);
        $requests = '() => performance.getEntriesByType("resource").filter((entry) => entry.name.includes("/flow-symbols")).length';

        static::assertSame(0, $page->evaluate($requests));

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->waitForFunction(sprintf('() => (%s)() === 1', $requests));
        $page->keyboard()->type('parquet');
        $page->waitForFunction('() => document.querySelector("#search-results [data-symbol-kind]") !== null');
        $page->keyboard()->press('Escape');
        $page->waitForFunction(self::IS_CLOSED);
        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('x');
        $browser->wait(300);

        static::assertSame(1, $page->evaluate($requests));
    }

    public function test_symbol_click_reports_result_kind(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::SYMBOLS);
        $page = $this->pageOf($browser);
        $page->evaluate(self::STAY_ON_PAGE);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction('() => document.querySelector("#search-results [data-symbol-kind]") !== null');
        $page->keyboard()->press('Enter');

        static::assertSame(
            [
                'name' => 'search:result_click',
                'properties' => [
                    'search_query' => 'parquet',
                    'result_position' => 1,
                    'search_scope' => 'All',
                    'result_kind' => 'symbol',
                    'symbol_kind' => 'fn',
                ],
            ],
            array_last($this->capturedEvents($browser)),
        );
    }

    public function test_result_click_closes_the_modal_when_the_page_does_not_change(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::SYMBOLS);
        $page = $this->pageOf($browser);
        $page->evaluate(self::STAY_ON_PAGE);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction(self::HAS_RESULTS);
        $page->keyboard()->press('Enter');

        $page->waitForFunction(self::IS_CLOSED);
        static::assertTrue($page->evaluate(self::IS_CLOSED));
    }

    public function test_failed_symbol_load_keeps_page_search_working(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->addInitScript(
            'window.__errors = []; const error = console.error; console.error = (...args) => { window.__errors.push(String(args[0])); error(...args); };',
        );
        $browser->visit('/');
        $this->fakePagefind($browser, self::RESULTS, self::SYMBOLS);
        $this->failSymbols($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction(self::HAS_RESULTS);

        static::assertSame(
            0,
            $page->evaluate('() => document.querySelectorAll("#search-results [data-symbol-kind]").length'),
        );
        static::assertSame(
            ['Parquet', 'Quick start', 'Read and write Parquet files', 'Performance optimizations'],
            $page->evaluate(self::ROWS),
        );
        static::assertContains(
            '[site-search] Symbol index failed to load',
            type_list(type_string())->assert($page->evaluate('() => window.__errors')),
        );
    }

    public function test_dsl_and_api_are_separate_scopes(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');
        $this->fakePagefind($browser, self::RESULTS, [...self::FUNCTIONS, self::SYMBOLS[2], self::SYMBOLS[3]]);
        $page = $this->pageOf($browser);

        $page->keyboard()->press('/');
        $page->waitForFunction(self::FOCUSED);
        $page->keyboard()->type('parquet');
        $page->waitForFunction('() => document.querySelector("#search-results [data-symbol-kind]") !== null');
        $page->keyboard()->press('Tab');
        $page->waitForFunction('() => document.querySelectorAll("#search-results [data-result]").length === 5');

        static::assertSame('DSL', $page->evaluate(self::ACTIVE_SCOPE));
        static::assertSame(
            ['fn', 'fn', 'fn', 'fn', 'fn'],
            $page->evaluate(
                '() => [...document.querySelectorAll("#search-results [data-symbol-kind]")].map((row) => row.dataset.symbolKind)',
            ),
        );

        $page->keyboard()->press('Tab');
        $page->waitForFunction('() => document.querySelectorAll("#search-results [data-result]").length === 2');

        static::assertSame('API', $page->evaluate(self::ACTIVE_SCOPE));
        static::assertSame(
            [
                ['class',  'ParquetLoader',                    'Flow\\ETL\\Adapter\\Parquet', 'API reference'],
                ['method', 'DataFrame::writeParquet() : void', 'Flow\\ETL\\API',              'API reference'],
            ],
            $page->evaluate(self::SYMBOL_ROWS),
        );
        static::assertSame(
            ['DSL' => '5', 'API' => '2'],
            $page->evaluate(
                '() => Object.fromEntries(["DSL", "API"].map((scope) => [scope, document.querySelector(`#search-modal [role=tab][data-scope=${scope}] [data-count]`).textContent]))',
            ),
        );
        static::assertSame(
            '2 results',
            $page->evaluate(
                '() => document.querySelector("#search-modal [data-site-search-target=summary]").textContent',
            ),
        );
    }
}
