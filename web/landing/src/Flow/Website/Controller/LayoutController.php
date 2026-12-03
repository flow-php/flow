<?php

declare(strict_types=1);

namespace Flow\Website\Controller;

use Symfony\Bundle\FrameworkBundle\Controller\AbstractController;
use Symfony\Component\HttpFoundation\Response;

final class LayoutController extends AbstractController
{
    public function hero(): Response
    {
        return $this->render('main/_hero.html.twig');
    }
}
