<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Integration;

use Flow\Website\Service\Documentation\Pages;
use Flow\Website\Service\Examples;
use PHPUnit\Framework\TestCase;

use function dirname;
use function file_exists;
use function mb_strtolower;
use function str_replace;

final class TagIconsTest extends TestCase
{
    public function test_every_tag_used_by_examples_has_an_icon(): void
    {
        $missing = [];

        foreach ((new Examples(dirname(__DIR__, 5) . '/content/examples'))->cards() as $card) {
            foreach ($card['tags'] as $tag) {
                $icon = str_replace(' ', '-', mb_strtolower($tag)) . '.svg';

                if (!file_exists(dirname(__DIR__, 5) . '/templates/tag_icons/' . $icon)) {
                    $missing[$tag] = $icon;
                }
            }
        }

        static::assertSame([], $missing);
    }

    public function test_every_tag_used_by_guides_has_an_icon(): void
    {
        $missing = [];

        foreach ((new Pages(dirname(__DIR__, 5) . '/content/guides'))->all() as $guide) {
            foreach ($guide->card()['tags'] as $tag) {
                $icon = str_replace(' ', '-', mb_strtolower($tag)) . '.svg';

                if (!file_exists(dirname(__DIR__, 5) . '/templates/tag_icons/' . $icon)) {
                    $missing[$tag] = $icon;
                }
            }
        }

        static::assertSame([], $missing);
    }
}
