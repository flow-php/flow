<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use PHPUnit\Framework\Attributes\TestWith;

use function array_fill;

final class HolidayThemeTest extends EndToEndTestCase
{
    private const string GIFT_STYLES = '() => { const { display, pointerEvents } = getComputedStyle(document.querySelector(".holiday-gift")); return [display, pointerEvents]; }';

    private const string HOLIDAY = '() => document.documentElement.getAttribute("data-holiday")';

    private const string LAYER_STYLES = '(property) => [".holiday-snow", ".holiday-string", ".holiday-elephant"].map((layer) => getComputedStyle(document.querySelector(layer))[property])';

    private const string PLAY_STATES = '() => document.getAnimations().filter((animation) => animation.animationName?.startsWith("holiday-")).map((animation) => animation.playState)';

    private const string STORED_CHOICE = '() => localStorage.getItem("holiday")';

    #[TestWith(['2026-12-19T12:00:00', null])]
    #[TestWith(['2026-12-20T12:00:00', 'on'])]
    #[TestWith(['2027-01-01T12:00:00', 'on'])]
    #[TestWith(['2027-01-02T12:00:00', null])]
    public function test_window_follows_the_visitor_clock(string $now, ?string $holiday): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime($now);
        $browser->visit('/');

        static::assertSame($holiday, $page->evaluate(self::HOLIDAY));
    }

    #[TestWith(['2026-06-15T12:00:00', 'on'])]
    #[TestWith(['2026-12-24T12:00:00', 'off'])]
    public function test_parameter_wins_over_the_date(string $now, string $parameter): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime($now);
        $browser->visit('/?holiday=' . $parameter);

        static::assertSame($parameter, $page->evaluate(self::HOLIDAY));
        static::assertNull($page->evaluate(self::STORED_CHOICE));
    }

    public function test_parameter_wins_over_the_stored_choice(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime('2026-12-24T12:00:00');
        $page->addInitScript('localStorage.setItem("holiday", "off")');
        $browser->visit('/?holiday=on');

        static::assertSame('on', $page->evaluate(self::HOLIDAY));
    }

    public function test_stored_choice_does_not_open_the_theme_out_of_the_window(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime('2026-06-15T12:00:00');
        $page->addInitScript('localStorage.setItem("holiday", "on")');
        $browser->visit('/');

        static::assertNull($page->evaluate(self::HOLIDAY));
        static::assertSame(2, $page->locator('.holiday-controls [role="switch"]')->count());
        static::assertSame(0, $page->locator('.holiday-controls >> visible=true')->count());
    }

    public function test_switch_stores_the_choice_and_reports_it(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime('2026-12-24T12:00:00');
        $browser->visit('/');

        $page->click('[role="switch"][aria-checked="true"] >> visible=true');

        static::assertSame('off', $page->evaluate(self::HOLIDAY));
        static::assertSame('off', $page->evaluate(self::STORED_CHOICE));
        static::assertSame(
            [['name' => 'site:holiday_change', 'properties' => ['holiday_effects' => 'off']]],
            $this->capturedEvents($browser),
        );

        $page->reload();

        static::assertSame('off', $page->evaluate(self::HOLIDAY));
    }

    public function test_click_wins_over_the_parameter_after_a_reload(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime('2026-06-15T12:00:00');
        $browser->visit('/?holiday=on');

        $page->click('[role="switch"][aria-checked="true"] >> visible=true');

        static::assertSame('?holiday=off', $page->evaluate('() => window.location.search'));

        $page->reload();

        static::assertSame('off', $page->evaluate(self::HOLIDAY));
        static::assertSame(1, $page->locator('[role="switch"] >> visible=true')->count());
    }

    public function test_both_switches_show_the_same_state(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime('2026-12-24T12:00:00');
        $browser->visit('/');

        $page->click('[role="switch"][aria-checked="true"] >> visible=true');

        static::assertSame(
            ['false', 'false'],
            $page->evaluate(
                '() => [...document.querySelectorAll("[role=switch]")].map((button) => button.getAttribute("aria-checked"))',
            ),
        );
    }

    public function test_mobile_nav_switch_turns_the_effects_off(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->setViewportSize(390, 844);
        $page->clock()->setFixedTime('2026-12-24T12:00:00');
        $browser->visit('/');

        static::assertSame(0, $page->locator('[role="switch"] >> visible=true')->count());

        $page->click('[aria-label="Open menu"]');
        $page->click('#mobile-nav [role="switch"][aria-checked="true"]');

        static::assertSame('off', $page->evaluate(self::HOLIDAY));
    }

    public function test_nothing_renders_out_of_the_window(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime('2026-06-15T12:00:00');
        $browser->visit('/');

        static::assertSame(['none', 'none', 'none'], $page->evaluate(self::LAYER_STYLES, 'display'));
        static::assertSame([], $page->evaluate(self::PLAY_STATES));
    }

    public function test_layers_never_take_a_click(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime('2026-12-24T12:00:00');
        $browser->visit('/');

        static::assertSame(['none', 'none', 'none'], $page->evaluate(self::LAYER_STYLES, 'pointerEvents'));
        static::assertSame(['-1', '-1', 'auto'], $page->evaluate(self::LAYER_STYLES, 'zIndex'));
    }

    #[TestWith(['2026-12-24T12:00:00', 'block'])]
    #[TestWith(['2027-01-02T12:00:00', 'none'])]
    public function test_gift_follows_the_theme_and_never_takes_a_click(string $now, string $display): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime($now);
        $browser->visit('/work-shop/blueprints/symfony-backoffice/');

        static::assertSame([$display, 'none'], $page->evaluate(self::GIFT_STYLES));
    }

    public function test_reduced_motion_stops_all_motion(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime('2026-12-24T12:00:00');
        $page->emulateMedia(['reducedMotion' => 'reduce']);
        $browser->visit('/');

        static::assertSame(['none', 'block', 'block'], $page->evaluate(self::LAYER_STYLES, 'display'));
        static::assertSame([], $page->evaluate(self::PLAY_STATES));
    }

    public function test_animations_pause_in_a_hidden_tab(): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->clock()->setFixedTime('2026-12-24T12:00:00');
        $browser->visit('/');
        $page->waitForSelector('[role="switch"][aria-checked="true"] >> visible=true');

        static::assertSame(array_fill(0, 8, 'running'), $page->evaluate(self::PLAY_STATES));

        $page->evaluate(
            '() => { Object.defineProperty(document, "hidden", { value: true }); document.dispatchEvent(new Event("visibilitychange")); }',
        );

        static::assertSame(array_fill(0, 8, 'paused'), $page->evaluate(self::PLAY_STATES));
    }
}
