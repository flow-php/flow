<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Unit\Service\Examples;

use Flow\Website\Service\Examples\ExampleMeta;
use Flow\Website\Service\Examples\InvalidExampleMetaException;
use Flow\Website\Tests\Context\ExampleMetaContext;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function str_repeat;

final class ExampleMetaTest extends TestCase
{
    private ExampleMetaContext $meta;

    protected function setUp(): void
    {
        $this->meta = new ExampleMetaContext();
    }

    protected function tearDown(): void
    {
        $this->meta->clean();
    }

    public function test_a_directory_without_meta_falls_back_to_the_default(): void
    {
        $meta = ExampleMeta::fromDirectory($this->meta->directoryWithout());

        static::assertSame(99, $meta->priority);
        static::assertFalse($meta->hidden);
        static::assertNull($meta->skipReason);
    }

    public function test_priority_and_hidden_are_read(): void
    {
        $meta = $this->meta->parse("priority: 3\nhidden: true\n");

        static::assertSame(3, $meta->priority);
        static::assertTrue($meta->hidden);
    }

    public function test_a_skip_reason_is_read(): void
    {
        static::assertSame(
            'needs credentials',
            $this->meta->parse("priority: 3\nrun:\n  skip: \"needs credentials\"\n")->skipReason,
        );
    }

    public function test_meta_without_a_run_key_has_no_skip_reason(): void
    {
        static::assertNull($this->meta->parse("priority: 3\n")->skipReason);
    }

    public function test_a_priority_left_at_the_default_is_a_hard_failure(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"priority" must be an integer other than 99/');

        $this->meta->parse("priority: 99\n");
    }

    public function test_meta_without_a_priority_is_a_hard_failure(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"priority" must be an integer other than 99/');

        $this->meta->parse("hidden: false\n");
    }

    public function test_a_non_boolean_hidden_is_a_hard_failure(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"hidden" must be a boolean/');

        $this->meta->parse("priority: 3\nhidden: \"yes\"\n");
    }

    public function test_an_unknown_top_level_key_is_a_hard_failure(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/unknown key "prioriy"/');

        $this->meta->parse("priority: 3\nprioriy: 3\n");
    }

    public function test_a_misspelled_run_key_is_a_hard_failure(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/unknown key "run.sikp"/');

        $this->meta->parse("priority: 3\nrun:\n  sikp: \"a\"\n");
    }

    public function test_run_must_be_a_map(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"run" must be a map/');

        $this->meta->parse("priority: 3\nrun: nope\n");
    }

    public function test_an_empty_skip_reason_is_a_hard_failure(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"run.skip" must be a non-empty string/');

        $this->meta->parse("priority: 3\nrun:\n  skip: \"   \"\n");
    }

    public function test_the_root_must_be_a_map(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"<root>" must be a map/');

        $this->meta->parse("just a string\n");
    }

    public function test_action_title_summary_and_tags_are_read(): void
    {
        $summary = str_repeat('s', 70);

        $meta = $this->meta->parse(
            "priority: 3\naction: Read\ntitle: Read a CSV file\nsummary: {$summary}\ntags: [CSV, Local]\n",
        );

        static::assertSame('Read', $meta->action);
        static::assertSame('Read a CSV file', $meta->title);
        static::assertSame($summary, $meta->summary);
        static::assertSame(['CSV', 'Local'], $meta->tags);
    }

    public function test_meta_without_the_new_keys_has_null_texts_and_no_tags(): void
    {
        $meta = $this->meta->parse("priority: 3\n");

        static::assertNull($meta->action);
        static::assertNull($meta->title);
        static::assertNull($meta->summary);
        static::assertSame([], $meta->tags);
    }

    public function test_a_title_longer_than_60_characters_is_a_hard_failure(): void
    {
        $title = str_repeat("\u{0105}", 60);

        static::assertSame($title, $this->meta->parse("priority: 3\ntitle: {$title}\n")->title);

        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"title" must be a non-empty string of at most 60 characters/');

        $this->meta->parse("priority: 3\ntitle: " . str_repeat('a', 61) . "\n");
    }

    public function test_an_empty_title_is_a_hard_failure(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"title" must be a non-empty string of at most 60 characters/');

        $this->meta->parse("priority: 3\ntitle: \"\"\n");
    }

    public function test_a_summary_shorter_than_70_characters_is_a_hard_failure(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"summary" must be a string of 70 to 155 characters/');

        $this->meta->parse("priority: 3\nsummary: " . str_repeat('s', 69) . "\n");
    }

    public function test_a_summary_longer_than_155_characters_is_a_hard_failure(): void
    {
        static::assertSame(
            str_repeat('s', 155),
            $this->meta->parse("priority: 3\nsummary: " . str_repeat('s', 155) . "\n")->summary,
        );

        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"summary" must be a string of 70 to 155 characters/');

        $this->meta->parse("priority: 3\nsummary: " . str_repeat('s', 156) . "\n");
    }

    public function test_an_action_longer_than_20_characters_is_a_hard_failure(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"action" must be a non-empty string of at most 20 characters/');

        $this->meta->parse("priority: 3\naction: " . str_repeat('a', 21) . "\n");
    }

    public function test_label_is_read(): void
    {
        static::assertSame('DBAL', $this->meta->parse("priority: 3\nlabel: DBAL\n")->label);
        static::assertNull($this->meta->parse("priority: 3\n")->label);
    }

    public function test_a_label_longer_than_30_characters_is_a_hard_failure(): void
    {
        static::assertSame(
            str_repeat('l', 30),
            $this->meta->parse("priority: 3\nlabel: " . str_repeat('l', 30) . "\n")->label,
        );

        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"label" must be a non-empty string of at most 30 characters/');

        $this->meta->parse("priority: 3\nlabel: " . str_repeat('l', 31) . "\n");
    }

    public function test_an_empty_label_is_a_hard_failure(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"label" must be a non-empty string of at most 30 characters/');

        $this->meta->parse("priority: 3\nlabel: ' '\n");
    }

    #[TestWith(["priority: 3\ntags: CSV\n"])]
    #[TestWith(["priority: 3\ntags: [1]\n"])]
    public function test_tags_must_be_a_list_of_strings(string $yaml): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"tags" must be a list of distinct non-empty strings/');

        $this->meta->parse($yaml);
    }

    public function test_duplicate_tags_are_a_hard_failure(): void
    {
        $this->expectException(InvalidExampleMetaException::class);
        $this->expectExceptionMessageMatches('/"tags" must be a list of distinct non-empty strings/');

        $this->meta->parse("priority: 3\ntags: [CSV, CSV]\n");
    }
}
