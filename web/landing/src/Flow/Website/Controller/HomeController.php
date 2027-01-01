<?php

declare(strict_types=1);

namespace Flow\Website\Controller;

use Symfony\Bundle\FrameworkBundle\Controller\AbstractController;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Routing\Attribute\Route;

final class HomeController extends AbstractController
{
    #[Route('/', name: 'home', options: ['sitemap' => true])]
    public function home(): Response
    {
        return $this->render('main/index.html.twig', []);
    }

    #[Route('/404.html', name: 'not_found', options: ['sitemap' => false])]
    public function notFound(): Response
    {
        return $this->render('main/not_found.html.twig', []);
    }

    #[Route('/posthog.js', name: 'posthog_loader', options: ['sitemap' => false])]
    public function posthogLoader(): Response
    {
        return $this->render('main/posthog.js.twig', [], new Response(headers: ['Content-Type' => 'text/javascript']));
    }

    #[Route('/sponsor/', name: 'sponsor', options: ['sitemap' => false])]
    public function sponsor(): Response
    {
        return $this->render('main/sponsor.html.twig', []);
    }
}
