<?php

declare(strict_types=1);

namespace Flow\Website\Controller;

use Flow\Website\Model\Documentation\Page;
use Flow\Website\Service\Documentation\Pages;
use Flow\Website\SocialCard\Guides\CardGenerator;
use RuntimeException;
use Symfony\Bundle\FrameworkBundle\Controller\AbstractController;
use Symfony\Component\DependencyInjection\Attribute\Autowire;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Routing\Attribute\Route;

use function array_filter;
use function array_slice;
use function arsort;
use function ksort;
use function uasort;
use function usort;

final class GuidesController extends AbstractController
{
    public function __construct(
        #[Autowire(service: 'guides.pages')]
        private readonly Pages $guides,
    ) {}

    #[Route('/guides/{slug}/', name: 'guides_guide')]
    public function guide(string $slug, CardGenerator $socialCards): Response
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

        return $this->render('guides/guide.html.twig', [
            'guide' => $guide,
            'slug' => $slug,
            'social_image' => $socialCards->generate($guide, $slug),
            'related' => array_slice($others, offset: 0, length: 3),
        ]);
    }

    #[Route('/guides/', name: 'guides', options: ['sitemap' => true])]
    public function index(): Response
    {
        $guides = [];
        $featured = [];
        $actions = [];
        $tags = [];

        foreach ($this->guides->all() as $guide) {
            $guides[$guide->path] = $guide;

            foreach ($guide->card()['actions'] as $action) {
                $actions[$action] = ($actions[$action] ?? 0) + 1;
            }

            foreach ($guide->card()['tags'] as $tag) {
                $tags[$tag] = ($tags[$tag] ?? 0) + 1;
            }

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

        ksort($actions);
        arsort($actions);
        ksort($tags);

        return $this->render('guides/index.html.twig', [
            'guides' => $guides,
            'featured' => $featured,
            'actions' => $actions,
            'tags' => $tags,
        ]);
    }
}
