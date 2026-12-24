<?php

declare(strict_types=1);

namespace Flow\Website\Controller;

use Flow\Website\Model\Documentation\Page;
use Flow\Website\Model\TagCounts;
use Flow\Website\Service\Documentation\Pages;
use Flow\Website\Service\Examples;
use Flow\Website\SocialCard\Guides\CardGenerator;
use Flow\Website\WorkShop\Listings;
use RuntimeException;
use Symfony\Bundle\FrameworkBundle\Controller\AbstractController;
use Symfony\Component\DependencyInjection\Attribute\Autowire;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Routing\Attribute\Route;

use function array_combine;
use function array_filter;
use function array_map;
use function array_slice;
use function count;
use function explode;
use function uasort;
use function usort;

final class GuidesController extends AbstractController
{
    /**
     * @param array<string, array{price: string, label: string}> $discounts
     */
    public function __construct(
        #[Autowire(service: 'guides.pages')]
        private readonly Pages $guides,
        #[Autowire(param: 'work_shop_discounts')]
        private readonly array $discounts,
    ) {}

    #[Route('/guides/{slug}/', name: 'guides_guide')]
    public function guide(string $slug, CardGenerator $socialCards, Examples $examples): Response
    {
        try {
            $guide = $this->guides->get($slug);
        } catch (RuntimeException) {
            throw $this->createNotFoundException();
        }

        $others = array_filter($this->guides->all(), static fn(Page $other): bool => $other->path !== $slug);

        usort(
            $others,
            static fn(Page $left, Page $right): int => (
                [$left->group() !== $guide->group(), $left->path] <=> [
                    $right->group() !== $guide->group(),
                    $right->path,
                ]
            ),
        );

        $workShop = $guide->workShop();
        $listing = $workShop === null ? null : new Listings()->findBySlug($workShop['listing']);

        return $this->render('guides/guide.html.twig', [
            'guide' => $guide,
            'slug' => $slug,
            'social_image' => $socialCards->generate($guide, $slug),
            'listing' => $listing,
            'listing_discount' => $listing === null ? null : $this->discounts[$listing->slug] ?? null,
            'related' => array_slice($others, offset: 0, length: 3),
            'examples' => array_map(static function (string $path) use ($examples): array {
                $segments = explode('/', $path);

                return [
                    'route' => count($segments) === 3 ? 'example_option' : 'example',
                    'arguments' => array_combine(
                        array_slice(['topic', 'example', 'option'], 0, count($segments)),
                        $segments,
                    ),
                    'meta' => $examples->meta(...$segments),
                    'action' => $examples->meta($segments[0])->action,
                ];
            }, $guide->examples()),
        ]);
    }

    #[Route('/guides/', name: 'guides', options: ['sitemap' => true])]
    public function index(): Response
    {
        $guides = [];
        $featured = [];

        foreach ($this->guides->all() as $guide) {
            $guides[$guide->path] = $guide;

            if ($guide->card()['featured']) {
                $featured[$guide->path] = $guide;
            }
        }

        uasort(
            $guides,
            static fn(Page $left, Page $right): int => (
                [$right->published(), $left->path] <=> [$left->published(), $right->path]
            ),
        );

        $counts = TagCounts::fromCards(array_map(
            static fn(Page $guide): array => $guide->card(),
            $this->guides->all(),
        ));

        return $this->render('guides/index.html.twig', [
            'guides' => $guides,
            'featured' => $featured,
            'actions' => $counts->actions(),
            'tags' => $counts->tags(),
        ]);
    }
}
