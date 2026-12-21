<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use function Flow\Types\DSL\type_string;

final class ApiMethodCardTest extends EndToEndTestCase
{
    public function test_first_method_card_shows_its_signature_after_the_viewer_mounted(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/type/flow.etl.api.dataframe/');
        $page = $this->pageOf($browser);
        $page->locator('[data-api-method] >> nth=0')->scrollIntoViewIfNeeded();
        $page->waitForSelector('[data-api-method] .cm-editor');

        static::assertStringContainsString(
            'function __construct(',
            type_string()->assert($page->evaluate(
                '() => document.querySelector("[data-api-method] .cm-content").textContent',
            )),
        );
    }

    public function test_type_name_in_a_signature_opens_its_class_page_and_keeps_highlighting(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/type/flow.etl.io.loader/');
        $page = $this->pageOf($browser);
        $page->locator('[data-api-method] >> nth=0')->scrollIntoViewIfNeeded();
        $page->waitForSelector('[data-api-method] .cm-type-link');

        static::assertNotSame(
            '',
            type_string()->assert($page->evaluate(
                '() => document.querySelector("[data-api-method] .cm-type-link > span")?.className ?? ""',
            )),
        );

        $page->locator(
            '[data-api-method] .cm-type-link[data-type-link$="/type/flow.etl.values.rows/"] >> nth=0',
        )->click();
        $page->waitForURL('**/type/flow.etl.values.rows/');

        static::assertStringEndsWith('/documentation/api/type/flow.etl.values.rows/', $page->url());
    }

    public function test_type_name_in_a_docblock_shows_a_tooltip_and_opens_its_class_page(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/type/flow.etl.api.dataframe/');
        $page = $this->pageOf($browser);
        $link = $page->locator('#method_batchby [data-api-throws] a.api-type-link');
        $link->scrollIntoViewIfNeeded();
        $link->hover();
        $page->waitForSelector('.type-tooltip');

        static::assertStringContainsString(
            'Flow\\ETL\\Foundation\\Exception\\InvalidArgumentException',
            type_string()->assert($page->evaluate('() => document.querySelector(".type-tooltip").textContent')),
        );

        $link->click();
        $page->waitForURL('**/type/flow.etl.foundation.exception.invalidargumentexception/');

        static::assertStringEndsWith('/type/flow.etl.foundation.exception.invalidargumentexception/', $page->url());
    }

    public function test_external_supertype_shows_its_origin_in_the_tooltip(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/type/flow.etl.io.filesystem.savemode/');
        $page = $this->pageOf($browser);
        $page->locator('[data-api-external-supertype] >> nth=0')->hover();
        $page->waitForSelector('.type-tooltip');

        static::assertSame(
            'Built into PHPUnitEnum',
            type_string()->assert($page->evaluate('() => document.querySelector(".type-tooltip").textContent')),
        );
        static::assertTrue($page->evaluate(
            '() => document.querySelector(".type-tooltip").getBoundingClientRect().left'
            . ' > document.querySelector("[data-api-external-supertype]").getBoundingClientRect().right',
        ));
    }

    public function test_function_filter_narrows_the_right_column_rows(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/namespace/flow.etl.dsl/?group=scalar-functions');
        $page = $this->pageOf($browser);
        $page->locator('[data-dsl-function-filter]')->fill('concat');

        static::assertSame(
            ['concat', 'concat_ws'],
            $page->evaluate(
                '() => [...document.querySelectorAll("[data-dsl-function-list] li:not([hidden])")].map((row) => row.textContent.trim())',
            ),
        );
    }

    public function test_group_filter_shows_one_group_and_a_fragment_switches_to_its_card(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/namespace/flow.etl.dsl/?group=data-frame');
        $page = $this->pageOf($browser);

        static::assertSame(
            ['data-frame'],
            $page->evaluate(
                '() => [...document.querySelectorAll("[data-function-group]")].filter((group) => !group.hidden).map((group) => group.dataset.functionGroup)',
            ),
        );

        $browser->visit('/documentation/api/namespace/flow.etl.dsl/?group=data-frame#function_from_array');
        $page = $this->pageOf($browser);

        static::assertSame(
            [false, 'extractors'],
            $page->evaluate(
                '() => [document.getElementById("function_from_array").closest("[data-function-group]").hidden, new URLSearchParams(location.search).get("group")]',
            ),
        );
    }

    public function test_group_link_filters_without_a_request_and_a_second_click_clears_the_filter(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/namespace/flow.etl.dsl/');
        $page = $this->pageOf($browser);
        $page->evaluate(
            '() => { window.boostedRequests = 0; document.body.addEventListener("htmx:beforeRequest", () => window.boostedRequests++); }',
        );
        $link = $page->locator('aside [data-api-nav-function-groups] a[data-function-filter-group-param="data-frame"]');

        $link->click();

        static::assertSame(
            [['data-frame'], '?group=data-frame#group_data-frame', 0],
            $page->evaluate(
                '() => [[...document.querySelectorAll("[data-function-group]")].filter((group) => !group.hidden).map((group) => group.dataset.functionGroup), location.search + location.hash, window.boostedRequests]',
            ),
        );

        $link->click();

        static::assertSame(
            [10, '', 0],
            $page->evaluate(
                '() => [[...document.querySelectorAll("[data-function-group]")].filter((group) => !group.hidden).length, location.search + location.hash, window.boostedRequests]',
            ),
        );
    }

    public function test_group_link_in_the_mobile_panel_filters_and_closes_the_panel(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/namespace/flow.etl.dsl/');
        $page = $this->pageOf($browser);
        $page->setViewportSize(390, 844);
        $page->locator('button[popovertarget="docs-mobile-nav"][popovertargetaction="show"]')->click();
        $page->locator('#docs-mobile-nav a[data-function-filter-group-param="extractors"]')->click();

        static::assertSame(
            [['extractors'], false],
            $page->evaluate(
                '() => [[...document.querySelectorAll("[data-function-group]")].filter((group) => !group.hidden).map((group) => group.dataset.functionGroup), document.getElementById("docs-mobile-nav").matches(":popover-open")]',
            ),
        );
    }
}
