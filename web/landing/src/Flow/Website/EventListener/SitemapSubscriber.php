<?php

declare(strict_types=1);

namespace Flow\Website\EventListener;

use Flow\Website\Blog\Posts;
use Flow\Website\Service\Documentation\DSLDefinitions;
use Flow\Website\Service\Documentation\Pages;
use Flow\Website\Service\Examples;
use Presta\SitemapBundle\Event\SitemapPopulateEvent;
use Presta\SitemapBundle\Sitemap\Url\UrlConcrete;
use Symfony\Component\DependencyInjection\Attribute\Autowire;
use Symfony\Component\EventDispatcher\EventSubscriberInterface;
use Symfony\Component\Routing\Generator\UrlGeneratorInterface;

use function array_map;
use function mb_strtolower;

final readonly class SitemapSubscriber implements EventSubscriberInterface
{
    public function __construct(
        private Examples $examples,
        private Posts $posts,
        private DSLDefinitions $dslDefinitions,
        private Pages $pages,
        #[Autowire(service: 'guides.pages')]
        private Pages $guides,
    ) {}

    public static function getSubscribedEvents(): array
    {
        return [
            SitemapPopulateEvent::class => 'populate',
        ];
    }

    public function populate(SitemapPopulateEvent $event): void
    {
        $this->populateExamples($event);
        $this->populateBlogPosts($event);
        $this->populateDocumentation($event);
        $this->populateGuides($event);
    }

    private function populateBlogPosts(SitemapPopulateEvent $event): void
    {
        $posts = $this->posts->all();

        foreach ($posts as $post) {
            $event->getUrlContainer()->addUrl(
                new UrlConcrete(
                    $event->getUrlGenerator()->generate(
                        'blog_post',
                        ['date' => $post->date->format('Y-m-d'), 'slug' => $post->slug],
                        UrlGeneratorInterface::ABSOLUTE_URL,
                    ),
                    changefreq: 'weekly',
                ),
                'blog',
            );
        }
    }

    private function populateDocumentation(SitemapPopulateEvent $event): void
    {
        $modules = $this->dslDefinitions->modules();

        foreach ($modules as $module) {
            $event->getUrlContainer()->addUrl(
                new UrlConcrete(
                    $event->getUrlGenerator()->generate(
                        'documentation_dsl',
                        ['module' => mb_strtolower($module->name)],
                        UrlGeneratorInterface::ABSOLUTE_URL,
                    ),
                    changefreq: 'weekly',
                ),
                'documentation',
            );

            foreach ($this->dslDefinitions->fromModule($module)->all() as $definition) {
                $event->getUrlContainer()->addUrl(
                    new UrlConcrete(
                        $event->getUrlGenerator()->generate(
                            'documentation_dsl_function',
                            ['module' => mb_strtolower($module->name), 'function' => $definition->slug()],
                            UrlGeneratorInterface::ABSOLUTE_URL,
                        ),
                        changefreq: 'weekly',
                    ),
                    'documentation',
                );
            }
        }

        foreach ($this->pages->all() as $page) {
            $event->getUrlContainer()->addUrl(
                new UrlConcrete(
                    $event->getUrlGenerator()->generate(
                        'documentation_page',
                        ['path' => $page->path],
                        UrlGeneratorInterface::ABSOLUTE_URL,
                    ),
                    changefreq: 'weekly',
                ),
                'documentation',
            );
        }
    }

    private function populateExamples(SitemapPopulateEvent $event): void
    {
        foreach ($this->examples->topics() as $topic) {
            foreach ($this->examples->examples($topic) as $example) {
                $options = $this->examples->options($topic, $example);
                $pages = $options === []
                    ? [['example', ['topic' => $topic, 'example' => $example]]]
                    : array_map(static fn(string $option): array => [
                        'example_option',
                        ['topic' => $topic, 'example' => $example, 'option' => $option],
                    ], $options);

                foreach ($pages as [$route, $arguments]) {
                    $event->getUrlContainer()->addUrl(
                        new UrlConcrete(
                            $event->getUrlGenerator()->generate(
                                $route,
                                $arguments,
                                UrlGeneratorInterface::ABSOLUTE_URL,
                            ),
                            changefreq: 'weekly',
                        ),
                        'examples',
                    );
                }
            }
        }
    }

    private function populateGuides(SitemapPopulateEvent $event): void
    {
        foreach ($this->guides->all() as $guide) {
            $event->getUrlContainer()->addUrl(
                new UrlConcrete(
                    $event->getUrlGenerator()->generate(
                        'guides_guide',
                        ['slug' => $guide->path],
                        UrlGeneratorInterface::ABSOLUTE_URL,
                    ),
                    changefreq: 'weekly',
                ),
                'guides',
            );
        }
    }
}
