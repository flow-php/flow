<?php

declare(strict_types=1);

namespace Flow\Website\Controller;

use Flow\Website\SocialCard\WorkShop\CardGenerator;
use Flow\Website\WorkShop\Listings;
use Symfony\Bundle\FrameworkBundle\Controller\AbstractController;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Routing\Attribute\Route;

use function file_get_contents;
use function Flow\Types\DSL\type_string;

final class WorkShopController extends AbstractController
{
    /**
     * @param array<string, string> $checkoutLinks
     * @param array<string, array{price: string, label: string}> $discounts
     */
    public function __construct(
        private readonly array $checkoutLinks,
        private readonly array $discounts,
    ) {}

    #[Route('/work-shop/', name: 'work_shop', options: ['sitemap' => false])]
    public function index(): Response
    {
        return $this->render('work-shop/index.html.twig', [
            'categories' => new Listings()->all(),
            'discounts' => $this->discounts,
        ]);
    }

    #[Route('/work-shop/blueprints/symfony-backoffice/', name: 'work_shop_blueprint_symfony', options: [
        'sitemap' => false,
    ])]
    public function blueprintSymfony(CardGenerator $socialCards): Response
    {
        return $this->render('work-shop/blueprints/symfony-backoffice/index.html.twig', [
            'listing_checkout_url' => $this->checkoutLinks['symfony_backoffice'] ?? null,
            'listing_discount' => $this->discounts['symfony-backoffice'] ?? null,
            'social_image' => $socialCards->generate(new Listings()->findBySlug('symfony-backoffice')),
        ]);
    }

    #[Route('/work-shop/blueprints/how-it-works/', name: 'work_shop_blueprint_how_it_works', options: [
        'sitemap' => false,
    ])]
    public function blueprintHowItWorks(): Response
    {
        return $this->render('work-shop/blueprints/how-it-works/index.html.twig', [
            'listing_checkout_url' => $this->checkoutLinks['symfony_backoffice'] ?? null,
        ]);
    }

    #[Route('/work-shop/ai/claude-skills/', name: 'work_shop_ai_claude_skills', options: [
        'sitemap' => false,
    ])]
    public function aiClaudeSkills(): Response
    {
        return $this->render('work-shop/ai/claude-skills/index.html.twig', [
            'listing_checkout_url' => $this->checkoutLinks['claude_skills'] ?? null,
            'listing_discount' => $this->discounts['claude-skills'] ?? null,
        ]);
    }

    #[Route('/work-shop/ai/how-it-works/', name: 'work_shop_ai_how_it_works', options: [
        'sitemap' => false,
    ])]
    public function aiHowItWorks(): Response
    {
        return $this->render('work-shop/ai/how-it-works/index.html.twig');
    }

    #[Route('/work-shop/sponsoring/1-month/', name: 'work_shop_sponsoring_1m', options: [
        'sitemap' => false,
    ])]
    public function sponsoring1Month(CardGenerator $socialCards): Response
    {
        return $this->render('work-shop/sponsoring/1-month/index.html.twig', [
            'listing_checkout_url' => $this->checkoutLinks['sponsoring_1m'] ?? null,
            'listing_discount' => $this->discounts['sponsoring-1-month'] ?? null,
            'social_image' => $socialCards->generate(new Listings()->findBySlug('sponsoring-1-month')),
        ]);
    }

    #[Route('/work-shop/sponsoring/6-months/', name: 'work_shop_sponsoring_6m', options: [
        'sitemap' => false,
    ])]
    public function sponsoring6Months(CardGenerator $socialCards): Response
    {
        return $this->render('work-shop/sponsoring/6-months/index.html.twig', [
            'listing_checkout_url' => $this->checkoutLinks['sponsoring_6m'] ?? null,
            'listing_discount' => $this->discounts['sponsoring-6-months'] ?? null,
            'social_image' => $socialCards->generate(new Listings()->findBySlug('sponsoring-6-months')),
        ]);
    }

    #[Route('/work-shop/sponsoring/12-months/', name: 'work_shop_sponsoring_12m', options: [
        'sitemap' => false,
    ])]
    public function sponsoring12Months(CardGenerator $socialCards): Response
    {
        return $this->render('work-shop/sponsoring/12-months/index.html.twig', [
            'listing_checkout_url' => $this->checkoutLinks['sponsoring_12m'] ?? null,
            'listing_discount' => $this->discounts['sponsoring-12-months'] ?? null,
            'social_image' => $socialCards->generate(new Listings()->findBySlug('sponsoring-12-months')),
        ]);
    }

    #[Route('/work-shop/success/', name: 'work_shop_success', options: ['sitemap' => false])]
    public function success(): Response
    {
        return $this->render('work-shop/success/index.html.twig');
    }

    #[Route('/work-shop/consulting/', name: 'work_shop_consulting', options: ['sitemap' => false])]
    public function consulting(CardGenerator $socialCards): Response
    {
        return $this->render('work-shop/consulting/index.html.twig', [
            'social_image' => $socialCards->generate(new Listings()->findBySlug('consulting')),
        ]);
    }

    #[Route('/work-shop/terms-of-sales/', name: 'work_shop_terms_of_sales', options: ['sitemap' => false])]
    public function termsOfSales(): Response
    {
        return $this->render('work-shop/terms-of-sales/index.html.twig', [
            'terms_markdown' => file_get_contents(
                type_string()->assert($this->getParameter('kernel.project_dir'))
                    . '/content/work-shop/terms-of-sales.md',
            ),
        ]);
    }

    #[Route('/work-shop/privacy-policy/', name: 'work_shop_privacy_policy', options: ['sitemap' => false])]
    public function privacyPolicy(): Response
    {
        return $this->render('work-shop/privacy-policy/index.html.twig', [
            'privacy_markdown' => file_get_contents(
                type_string()->assert($this->getParameter('kernel.project_dir'))
                    . '/content/work-shop/privacy-policy.md',
            ),
        ]);
    }
}
