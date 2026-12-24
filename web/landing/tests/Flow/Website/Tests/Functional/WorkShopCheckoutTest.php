<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use PHPUnit\Framework\Attributes\TestWith;
use Playwright\Network\RouteInterface;

final class WorkShopCheckoutTest extends EndToEndTestCase
{
    private const string BUY = 'main a[data-controller~="work-shop-checkout"]';

    private const string LISTING = '/work-shop/blueprints/symfony-backoffice/';

    public function test_buy_link_carries_the_campaign_of_the_page(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit(self::LISTING . '?utm_source=x&utm_campaign=sale&ref=other');

        static::assertSame(
            ['utm_source' => 'x', 'utm_campaign' => 'sale'],
            $this->checkoutSource($this->pageOf($browser)),
        );
    }

    public function test_buy_link_names_the_page_that_led_to_the_listing(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/guides/stream-large-csv-download-in-symfony/');
        $page = $this->pageOf($browser);
        $page->click('[data-work-shop-link] a');
        $page->waitForURL('**' . self::LISTING);

        $source = $this->checkoutSource($page);
        static::assertSame('/guides/stream-large-csv-download-in-symfony/', $source['utm_content'] ?? null);
        static::assertSame($page->evaluate('() => window.location.host'), $source['utm_source'] ?? null);
    }

    public function test_direct_visit_adds_no_source(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit(self::LISTING);

        static::assertSame([], $this->checkoutSource($this->pageOf($browser)));
    }

    public function test_opening_the_checkout_is_reported_with_its_source(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $page = $this->pageOf($browser);
        $page->route('https://buy.polar.sh/**', static fn(RouteInterface $route) => $route->abort());
        $browser->visit(self::LISTING . '?utm_source=x');

        $page->click(self::BUY);

        static::assertSame(
            [[
                'name' => 'work_shop:checkout_open',
                'properties' => ['listing' => 'Symfony Backoffice Blueprint', 'utm_source' => 'x'],
            ]],
            $this->capturedEventsNamed($browser, 'work_shop:checkout_open'),
        );
    }

    #[TestWith([
        '?checkout_id=0199d2a4-5f0e-7c11-9a53-3f1f6f0c2b11',
        [['name' => 'work_shop:order_complete', 'properties' => null]],
    ])]
    #[TestWith(['?checkout_id=nope', []])]
    #[TestWith(['', []])]
    public function test_only_a_finished_order_is_reported(string $query, array $events): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit('/work-shop/success/' . $query);

        static::assertSame($events, $this->capturedEvents($browser));
    }
}
