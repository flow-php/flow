<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Integration;

use Flow\Website\Service\Examples;
use Flow\Website\Service\Examples\ExampleNotFound;
use PHPUnit\Framework\TestCase;
use RuntimeException;

use function array_map;

final class ExamplesTest extends TestCase
{
    public function test_description_merges_example_and_option_levels(): void
    {
        $path = __DIR__ . '/../Fixtures/WithMergedDescriptions';
        $service = new Examples($path);

        $result = $service->description('merged_topic', 'example_with_both', 'option_a');

        static::assertNotNull($result);
        static::assertStringContainsString('Example level intro.', $result);
        static::assertStringContainsString('---', $result);
        static::assertStringContainsString('Option specific details.', $result);
    }

    public function test_description_returns_only_option_when_no_example_level(): void
    {
        $path = __DIR__ . '/../Fixtures/Valid';
        $service = new Examples($path);

        $result = $service->description('topic_3', 'example_1');

        // Valid fixture topic_3/example_1 is a 2-level example (no options), so no merge logic applies
        static::assertNull($result);
    }

    public function test_playground_url_for_example_with_option(): void
    {
        $path = __DIR__ . '/../Fixtures/Valid';
        $service = new Examples($path);

        $result = $service->playgroundUrl('topic_1', 'example_1', 'option_1');

        static::assertSame(
            [
                'name' => 'example_option_playground',
                'arguments' => [
                    'topic' => 'topic_1',
                    'example' => 'example_1',
                    'option' => 'option_1',
                ],
            ],
            $result,
        );
    }

    public function test_playground_url_for_example_without_option(): void
    {
        $path = __DIR__ . '/../Fixtures/Valid';
        $service = new Examples($path);

        $result = $service->playgroundUrl('topic_1', 'example_1');

        static::assertSame(
            [
                'name' => 'example_playground',
                'arguments' => [
                    'topic' => 'topic_1',
                    'example' => 'example_1',
                ],
            ],
            $result,
        );
    }

    public function test_return_topic_example_code(): void
    {
        $path = __DIR__ . '/../Fixtures/Valid';
        $service = new Examples($path);

        static::assertStringContainsString('example code file', $service->code('topic_3', 'example_1'));
    }

    public function test_return_topic_examples_list(): void
    {
        $path = __DIR__ . '/../Fixtures/Valid';
        $service = new Examples($path);

        static::assertEqualsCanonicalizing(
            $service->examples('topic_2'),
            [
                'example_1',
                'example_2',
            ],
        );
    }

    public function test_return_topics_list(): void
    {
        $path = __DIR__ . '/../Fixtures/Valid';
        $service = new Examples($path);

        static::assertEqualsCanonicalizing($service->topics(), [
            'topic_1',
            'topic_2',
            'topic_3',
        ]);
    }

    public function test_throw_exception_when_example_code_does_not_exists(): void
    {
        $path = __DIR__ . '/../Fixtures/InvalidCode';
        $service = new Examples($path);

        $this->expectException(ExampleNotFound::class);
        $this->expectExceptionMessageIsOrContains('Example "topic_1/example_1" does not exist.');

        $service->code('topic_1', 'example_1');
    }

    public function test_throw_exception_when_topic_directory_does_not_exists(): void
    {
        $path = __DIR__ . '/../Fixtures/InvalidExample';
        $service = new Examples($path);

        $this->expectException(ExampleNotFound::class);
        $this->expectExceptionMessageIsOrContains('Topic "non_existing_topic" does not exist.');

        $service->examples('non_existing_topic');
    }

    public function test_throw_exception_when_topic_directory_is_empty(): void
    {
        $path = __DIR__ . '/../Fixtures/InvalidExample';
        $service = new Examples($path);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Topic "topic_1" doesn\'t have any example, there should be at least one example in path',
        );

        $service->examples('topic_1');
    }

    public function test_a_card_of_an_example_with_options_lists_its_variants(): void
    {
        $service = new Examples(__DIR__ . '/../Fixtures/WithDataFiles');

        static::assertSame(
            [
                'topic' => 'data_topic',
                'example' => 'option_example',
                'route' => [
                    'name' => 'example_option',
                    'arguments' => ['topic' => 'data_topic', 'example' => 'option_example', 'option' => 'option_1'],
                ],
                'title' => 'Fixture example with options',
                'summary' => 'A fixture example with one option, used to test the variants of a card on the examples hub.',
                'actions' => ['Read'],
                'tags' => ['CSV'],
                'variants' => [
                    [
                        'option' => 'option_1',
                        'label' => null,
                        'route' => [
                            'name' => 'example_option',
                            'arguments' => [
                                'topic' => 'data_topic',
                                'example' => 'option_example',
                                'option' => 'option_1',
                            ],
                        ],
                    ],
                ],
            ],
            $service->cards()[1],
        );
    }

    public function test_cards_are_ordered_by_topic_then_example_priority(): void
    {
        $service = new Examples(__DIR__ . '/../Fixtures/Valid');

        static::assertSame(
            [
                ['topic_1', 'example_1', 'Read',  'Fixture topic 1 example 1'],
                ['topic_1', 'example_2', 'Read',  'Fixture topic 1 example 2'],
                ['topic_2', 'example_1', 'Write', 'Fixture topic 2 example 1'],
                ['topic_2', 'example_2', 'Write', 'Fixture topic 2 example 2'],
                ['topic_3', 'example_1', 'Join',  'Fixture topic 3 example 1'],
            ],
            array_map(static fn(array $card): array => [
                $card['topic'],
                $card['example'],
                $card['actions'][0],
                $card['title'],
            ], $service->cards()),
        );
        static::assertSame(
            ['name' => 'example', 'arguments' => ['topic' => 'topic_1', 'example' => 'example_1']],
            $service->cards()[0]['route'],
        );
        static::assertSame(['CSV'], $service->cards()[0]['tags']);
        static::assertSame([], $service->cards()[0]['variants']);
    }

    public function test_examples_navigation_carries_the_tags(): void
    {
        static::assertSame(
            ['CSV'],
            new Examples(__DIR__ . '/../Fixtures/Valid')->examplesNavigation('topic_1')['example_1']['tags'],
        );
    }

    public function test_topics_navigation_carries_the_action_as_label_and_the_count_of_examples(): void
    {
        $topic = new Examples(__DIR__ . '/../Fixtures/Valid')->topicsNavigation()['topic_1'];

        static::assertSame('Read', $topic['label']);
        static::assertSame(2, $topic['count']);
    }

    public function test_navigation_and_card_variants_carry_the_label(): void
    {
        $service = new Examples(__DIR__ . '/../Fixtures/WithDataFiles');

        static::assertSame('With options', $service->examplesNavigation('data_topic')['option_example']['label']);
        static::assertNull($service->examplesNavigation('data_topic')['plain_example']['label']);
        static::assertNull($service->optionsNavigation('data_topic', 'option_example')['option_1']['label']);
        static::assertNull($service->cards()[1]['variants'][0]['label']);
    }

    public function test_meta_of_an_unknown_example_throws(): void
    {
        $service = new Examples(__DIR__ . '/../Fixtures/Valid');

        $this->expectException(ExampleNotFound::class);
        $this->expectExceptionMessageIsOrContains('Example "topic_1/example_9" does not exist.');

        $service->meta('topic_1', 'example_9');
    }

    public function test_meta_of_an_unknown_option_throws(): void
    {
        $service = new Examples(__DIR__ . '/../Fixtures/WithDataFiles');

        $this->expectException(ExampleNotFound::class);
        $this->expectExceptionMessageIsOrContains('Option "data_topic/option_example/missing" does not exist.');

        $service->meta('data_topic', 'option_example', 'missing');
    }

    public function test_meta_reads_the_three_levels(): void
    {
        $service = new Examples(__DIR__ . '/../Fixtures/WithDataFiles');

        static::assertSame('Read', $service->meta('data_topic')->action);
        static::assertSame('Fixture example with options', $service->meta('data_topic', 'option_example')->title);
        static::assertSame('Fixture option 1', $service->meta('data_topic', 'option_example', 'option_1')->title);
    }

    public function test_throw_exception_when_topics_directory_is_empty(): void
    {
        $path = __DIR__ . '/../Fixtures/InvalidTopic';
        $service = new Examples($path);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Topics root directory doesn\'t exists, it should be located in path:',
        );

        $service->topics();
    }
}
