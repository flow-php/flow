<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

final class GuideFilterTest extends EndToEndTestCase
{
    private const string VISIBLE_CARDS = '() => [...document.querySelectorAll("[data-guide-card]")].filter((card) => card.offsetParent !== null).map((card) => card.dataset.guideCard)';

    public function test_every_click_on_a_badge_reports_the_filter(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit('/guides/');
        $page = $this->pageOf($browser);
        $page->waitForSelector('[data-guide-filter-selected]');

        $page->click('details:has([data-guide-filter-actions]):not([open]) > summary');
        $page->click('[data-guide-filter-actions] button[data-guide-filter-tag-param="Read"]');
        $page->click('[data-guide-card="read-large-csv-file-in-php"] button[data-guide-filter-tag-param="CSV"]');
        $page->click('details:has([data-guide-filter-actions]):not([open]) > summary');
        $page->click('[data-guide-filter-actions] button[data-guide-filter-tag-param="Read"]');

        static::assertSame(
            [
                [
                    'name' => 'guides:filter_change',
                    'properties' => [
                        'filter' => 'Read',
                        'filter_kind' => 'action',
                        'filter_selected' => true,
                        'filter_source' => 'bar',
                        'active_filters' => ['Read'],
                        'guides_shown' => 5,
                    ],
                ],
                [
                    'name' => 'guides:filter_change',
                    'properties' => [
                        'filter' => 'CSV',
                        'filter_kind' => 'topic',
                        'filter_selected' => true,
                        'filter_source' => 'card',
                        'active_filters' => ['Read', 'CSV'],
                        'guides_shown' => 1,
                    ],
                ],
                [
                    'name' => 'guides:filter_change',
                    'properties' => [
                        'filter' => 'Read',
                        'filter_kind' => 'action',
                        'filter_selected' => false,
                        'filter_source' => 'bar',
                        'active_filters' => ['CSV'],
                        'guides_shown' => 3,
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
        $page->waitForSelector('[data-guide-filter-selected]');

        $page->click('details:has([data-guide-filter-bar]):not([open]) > summary');
        $page->click('[data-guide-filter-bar] button[data-guide-filter-tag-param="CSV"]');

        static::assertSame(
            [
                'import-csv-file-into-mysql-or-postgresql-in-php',
                'read-large-csv-file-in-php',
                'stream-large-csv-download-in-symfony',
            ],
            $page->evaluate(self::VISIBLE_CARDS),
        );
        static::assertTrue($page->evaluate(
            '() => document.querySelector(\'[data-guide-filter-bar] button[data-guide-filter-tag-param="JSON"]\').disabled',
        ));
        static::assertFalse($page->evaluate(
            '() => document.querySelector("[data-guide-featured]").offsetParent !== null',
        ));

        $page->click(
            '[data-guide-card="stream-large-csv-download-in-symfony"] button[data-guide-filter-tag-param="Symfony"]',
        );

        static::assertSame(['stream-large-csv-download-in-symfony'], $page->evaluate(self::VISIBLE_CARDS));
        static::assertSame('#CSV,Symfony', $page->evaluate('() => window.location.hash'));

        $page->click('details:has([data-guide-filter-bar]):not([open]) > summary');
        $page->click('[data-guide-filter-bar] button[data-guide-filter-tag-param="CSV"]');
        $page->click('[data-guide-filter-bar] button[data-guide-filter-tag-param="Symfony"]');

        static::assertTrue($page->evaluate(
            '() => [...document.querySelectorAll("[data-guide-card]")].every((card) => card.offsetParent !== null)',
        ));
        static::assertSame('', $page->evaluate('() => window.location.hash'));
    }

    public function test_tags_from_the_address_are_selected_when_the_page_opens(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/guides/#S3,Azure');
        $page = $this->pageOf($browser);
        $page->waitForSelector('[data-guide-filter-selected][data-active]');

        static::assertSame(
            ['read-large-file-from-s3-in-php', 'upload-large-file-to-s3-in-php'],
            $page->evaluate(self::VISIBLE_CARDS),
        );

        $page->click('details:has([data-guide-filter-actions]):not([open]) > summary');
        $page->click('[data-guide-filter-actions] button[data-guide-filter-tag-param="Write"]');

        static::assertSame(['upload-large-file-to-s3-in-php'], $page->evaluate(self::VISIBLE_CARDS));
        static::assertSame('#S3,Azure,Write', $page->evaluate('() => window.location.hash'));
    }
}
