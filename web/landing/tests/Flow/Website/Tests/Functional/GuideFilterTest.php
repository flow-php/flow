<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

final class GuideFilterTest extends EndToEndTestCase
{
    private const string VISIBLE_CARDS = '() => [...document.querySelectorAll("[data-tag-filter-card]")].filter((card) => card.offsetParent !== null).map((card) => card.dataset.tagFilterCard)';

    public function test_an_open_menu_closes_on_escape_and_on_an_outside_click(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/guides/');
        $page = $this->pageOf($browser);
        $page->waitForSelector('[data-tag-filter-selected]');

        $page->click('details:has([data-tag-filter-actions]):not([open]) > summary');
        $page->keyboard()->press('Escape');

        static::assertSame(0, $page->evaluate('() => document.querySelectorAll("details[open]").length'));

        $page->click('details:has([data-tag-filter-actions]):not([open]) > summary');
        $page->click('h1');

        static::assertSame(0, $page->evaluate('() => document.querySelectorAll("details[open]").length'));
    }

    public function test_every_click_on_a_badge_reports_the_filter(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit('/guides/');
        $page = $this->pageOf($browser);
        $page->waitForSelector('[data-tag-filter-selected]');

        $page->click('details:has([data-tag-filter-actions]):not([open]) > summary');
        $page->click('[data-tag-filter-actions] button[data-tag-filter-tag-param="Read"]');
        $page->click('[data-tag-filter-card="read-large-csv-file-in-php"] button[data-tag-filter-tag-param="CSV"]');
        $page->click('details:has([data-tag-filter-actions]):not([open]) > summary');
        $page->click('[data-tag-filter-actions] button[data-tag-filter-tag-param="Read"]');

        static::assertSame(
            [
                [
                    'name' => 'site:filter_change',
                    'properties' => [
                        'hub' => 'guides',
                        'filter' => 'Read',
                        'filter_kind' => 'action',
                        'filter_selected' => true,
                        'filter_source' => 'bar',
                        'active_filters' => ['Read'],
                        'items_shown' => 5,
                    ],
                ],
                [
                    'name' => 'site:filter_change',
                    'properties' => [
                        'hub' => 'guides',
                        'filter' => 'CSV',
                        'filter_kind' => 'topic',
                        'filter_selected' => true,
                        'filter_source' => 'card',
                        'active_filters' => ['Read', 'CSV'],
                        'items_shown' => 1,
                    ],
                ],
                [
                    'name' => 'site:filter_change',
                    'properties' => [
                        'hub' => 'guides',
                        'filter' => 'Read',
                        'filter_kind' => 'action',
                        'filter_selected' => false,
                        'filter_source' => 'bar',
                        'active_filters' => ['CSV'],
                        'items_shown' => 4,
                    ],
                ],
            ],
            $this->capturedEvents($browser),
        );
    }

    public function test_selected_tags_narrow_the_guides_and_a_second_click_brings_them_back(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/guides/');
        $page = $this->pageOf($browser);
        $page->waitForSelector('[data-tag-filter-selected]');

        $page->click('details:has([data-tag-filter-bar]):not([open]) > summary');
        $page->click('[data-tag-filter-bar] button[data-tag-filter-tag-param="CSV"]');

        static::assertSame(
            [
                'import-csv-file-in-symfony-with-messenger',
                'import-csv-file-into-mysql-or-postgresql-in-php',
                'read-large-csv-file-in-php',
                'stream-large-csv-download-in-symfony',
            ],
            $page->evaluate(self::VISIBLE_CARDS),
        );
        static::assertTrue($page->evaluate(
            '() => document.querySelector(\'[data-tag-filter-bar] button[data-tag-filter-tag-param="JSON"]\').disabled',
        ));
        static::assertFalse($page->evaluate(
            '() => document.querySelector("[data-guide-featured]").offsetParent !== null',
        ));

        $page->click(
            '[data-tag-filter-card="stream-large-csv-download-in-symfony"] button[data-tag-filter-tag-param="Symfony"]',
        );

        static::assertSame(
            ['import-csv-file-in-symfony-with-messenger', 'stream-large-csv-download-in-symfony'],
            $page->evaluate(self::VISIBLE_CARDS),
        );
        static::assertSame('#CSV,Symfony', $page->evaluate('() => window.location.hash'));

        $page->click('details:has([data-tag-filter-bar]):not([open]) > summary');
        $page->click('[data-tag-filter-bar] button[data-tag-filter-tag-param="CSV"]');
        $page->click('[data-tag-filter-bar] button[data-tag-filter-tag-param="Symfony"]');

        static::assertTrue($page->evaluate(
            '() => [...document.querySelectorAll("[data-tag-filter-card]")].every((card) => card.offsetParent !== null)',
        ));
        static::assertSame('', $page->evaluate('() => window.location.hash'));
    }

    public function test_tags_from_the_address_are_selected_when_the_page_opens(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/guides/#S3,Azure');
        $page = $this->pageOf($browser);
        $page->waitForSelector('[data-tag-filter-selected][data-active]');

        static::assertSame(
            ['read-large-file-from-s3-in-php', 'upload-large-file-to-s3-in-php'],
            $page->evaluate(self::VISIBLE_CARDS),
        );

        $page->click('details:has([data-tag-filter-actions]):not([open]) > summary');
        $page->click('[data-tag-filter-actions] button[data-tag-filter-tag-param="Write"]');

        static::assertSame(['upload-large-file-to-s3-in-php'], $page->evaluate(self::VISIBLE_CARDS));
        static::assertSame('#S3,Azure,Write', $page->evaluate('() => window.location.hash'));
    }
}
