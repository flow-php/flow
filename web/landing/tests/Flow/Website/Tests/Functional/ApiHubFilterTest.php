<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;

final class ApiHubFilterTest extends EndToEndTestCase
{
    public function test_bridges_in_the_kind_menu_hides_adapter_cards_and_the_featured_card(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/');
        $page = $this->pageOf($browser);
        $page->locator('[data-api-hub-filters] details >> nth=0 >> summary')->click();
        $page->locator('[data-tag-filter-actions] button[data-tag-filter-tag-param="Bridges"]')->click();

        static::assertFalse(
            type_boolean()->assert($page->locator('#adapters [data-api-hub-package] >> nth=0')->isVisible()),
        );
        static::assertFalse(type_boolean()->assert($page->locator('#adapters h2')->isVisible()));
        static::assertFalse(type_boolean()->assert($page->locator('[data-api-hub-featured]')->isVisible()));
        static::assertFalse(
            type_boolean()->assert($page->locator('#core [data-api-hub-package] >> nth=1')->isVisible()),
        );
        static::assertTrue(
            type_boolean()->assert($page->locator('#bridges [data-api-hub-package] >> nth=0')->isVisible()),
        );
    }

    public function test_core_in_the_kind_menu_shows_etl_and_cli_only(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/');
        $page = $this->pageOf($browser);
        $page->locator('[data-api-hub-filters] details >> nth=0 >> summary')->click();
        $page->locator('[data-tag-filter-actions] button[data-tag-filter-tag-param="Core"]')->click();

        static::assertSame(
            '["/documentation/api/package/flow-php/etl/","/documentation/api/package/flow-php/cli/"]',
            type_string()->assert($page->evaluate(
                '() => JSON.stringify([...document.querySelectorAll("[data-api-hub-package]")].filter((card) => !card.hidden).map((card) => card.querySelector("h2 a, h3 a").getAttribute("href")))',
            )),
        );
    }

    public function test_a_technology_narrows_the_cards(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/');
        $page = $this->pageOf($browser);
        $all = type_integer()->assert($page->evaluate(
            '() => [...document.querySelectorAll("[data-api-hub-package]")].filter((card) => !card.hidden).length',
        ));
        $page->locator('[data-api-hub-filters] details >> nth=1 >> summary')->click();
        $page->locator('[data-tag-filter-bar] button[data-tag-filter-tag-param="Parquet"]')->click();
        $shown = type_integer()->assert($page->evaluate(
            '() => [...document.querySelectorAll("[data-api-hub-package]")].filter((card) => !card.hidden).length',
        ));

        static::assertGreaterThan(0, $shown);
        static::assertLessThan($all, $shown);
    }

    public function test_a_package_shows_under_each_of_its_technologies(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/');
        $page = $this->pageOf($browser);
        $page->locator('[data-api-hub-filters] details >> nth=1 >> summary')->click();
        $page->locator('[data-tag-filter-bar] button[data-tag-filter-tag-param="Symfony"]')->click();

        static::assertContains(
            'flow-php/symfony-postgresql-bundle',
            type_list(type_string())
                ->assert($page->evaluate(
                    '() => [...document.querySelectorAll("[data-api-hub-package]")].filter((card) => !card.hidden).map((card) => card.querySelector("h3").textContent.trim())',
                )),
        );
    }
}
