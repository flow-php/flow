<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Integration;

use Flow\Website\Service\Documentation\Pages;
use Flow\Website\WorkShop\Listings;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function dirname;

final class WorkShopLinksTest extends TestCase
{
    #[TestWith(['web/landing/content/guides'])]
    #[TestWith(['documentation'])]
    public function test_every_work_shop_link_has_a_listing_with_a_page_and_an_image(string $pages): void
    {
        $root = dirname(__DIR__, 7);
        $linked = 0;

        foreach (new Pages($root . '/' . $pages)->all() as $page) {
            $link = $page->workShop();

            if ($link === null) {
                continue;
            }

            $listing = new Listings()->findBySlug($link['listing']);
            static::assertNotNull($listing->route, $page->path);
            static::assertNotNull($listing->linkTitle, $page->path);
            static::assertFileExists($root . '/web/landing/assets/' . $link['image'], $page->path);
            $linked++;
        }

        static::assertGreaterThan(0, $linked);
    }
}
