<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Unit\Service\Code;

use Flow\Website\Service\Code\PhpSample;
use PHPUnit\Framework\TestCase;

final class PhpSampleTest extends TestCase
{
    public function test_blank_lines_around_imports_stay_in_prelude_and_body(): void
    {
        $source = "<?php\n\nuse Foo\\Bar;\n\n\necho 1;\n";

        static::assertEquals(
            new PhpSample($source, "<?php\n\n", "use Foo\\Bar;\n", "\n\necho 1;\n", 1),
            PhpSample::fromSource($source),
        );
    }

    public function test_braced_namespace_stops_the_scan(): void
    {
        $source = "<?php\n\nnamespace Foo {\n    use Bar\\Baz;\n}\n";

        static::assertEquals(new PhpSample($source, '', '', $source, 0), PhpSample::fromSource($source));
    }

    public function test_comments_between_use_statements_stay_in_imports(): void
    {
        $source = "<?php\n\n// sample\nuse A\\B;\n// readers\n/** writers */\nuse C\\D;\n\necho 1;\n";

        static::assertEquals(
            new PhpSample(
                $source,
                "<?php\n\n// sample\n",
                "use A\\B;\n// readers\n/** writers */\nuse C\\D;\n",
                "\necho 1;\n",
                2,
            ),
            PhpSample::fromSource($source),
        );
    }

    public function test_declare_strict_types_belongs_to_prelude(): void
    {
        $source = "<?php\n\ndeclare(strict_types=1);\n\nnamespace App;\n\nuse Foo\\Bar;\n\necho 1;\n";

        static::assertEquals(
            new PhpSample(
                $source,
                "<?php\n\ndeclare(strict_types=1);\n\nnamespace App;\n\n",
                "use Foo\\Bar;\n",
                "\necho 1;\n",
                1,
            ),
            PhpSample::fromSource($source),
        );
    }

    public function test_grouped_use_counts_every_name(): void
    {
        $source = "<?php\n\nuse Flow\\ETL\\{A, B, C};\n\necho 1;\n";

        static::assertEquals(
            new PhpSample($source, "<?php\n\n", "use Flow\\ETL\\{A, B, C};\n", "\necho 1;\n", 3),
            PhpSample::fromSource($source),
        );
    }

    public function test_multi_line_grouped_use_is_one_import_block(): void
    {
        $source = "<?php\n\nuse Flow\\ETL\\{\n    A,\n    B\n};\n\necho 1;\n";

        static::assertEquals(
            new PhpSample($source, "<?php\n\n", "use Flow\\ETL\\{\n    A,\n    B\n};\n", "\necho 1;\n", 2),
            PhpSample::fromSource($source),
        );
    }

    public function test_sample_with_only_imports_has_empty_body(): void
    {
        $source = "<?php\n\nuse Foo\\Bar;";

        static::assertEquals(
            new PhpSample($source, "<?php\n\n", 'use Foo\\Bar;', '', 1),
            PhpSample::fromSource($source),
        );
    }

    public function test_sample_without_imports_keeps_whole_source_as_body(): void
    {
        $source = "<?php\n\ndeclare(strict_types=1);\n\necho 1;\n";

        static::assertEquals(new PhpSample($source, '', '', $source, 0), PhpSample::fromSource($source));
    }

    public function test_use_function_and_use_const_are_imports(): void
    {
        $source = "<?php\n\nuse function Flow\\ETL\\DSL\\{df, ref};\nuse const Foo\\BAR;\n\necho 1;\n";

        static::assertEquals(
            new PhpSample(
                $source,
                "<?php\n\n",
                "use function Flow\\ETL\\DSL\\{df, ref};\nuse const Foo\\BAR;\n",
                "\necho 1;\n",
                3,
            ),
            PhpSample::fromSource($source),
        );
    }

    public function test_use_inside_closure_in_body_is_not_an_import(): void
    {
        $source = "<?php\n\nuse Foo\\Bar;\n\n\$x = 1;\n\$f = function () use (\$x) {};\nuse Baz\\Qux;\n";

        static::assertEquals(
            new PhpSample(
                $source,
                "<?php\n\n",
                "use Foo\\Bar;\n",
                "\n\$x = 1;\n\$f = function () use (\$x) {};\nuse Baz\\Qux;\n",
                1,
            ),
            PhpSample::fromSource($source),
        );
    }

    public function test_source_without_open_tag_splits_imports(): void
    {
        $sample = PhpSample::fromSource("use Foo\\Bar;\nuse Baz\\{A, B};\n\nnew Bar();\n");

        static::assertSame('', $sample->prelude);
        static::assertSame("use Foo\\Bar;\nuse Baz\\{A, B};\n", $sample->imports);
        static::assertSame("\nnew Bar();\n", $sample->body);
        static::assertSame(3, $sample->importCount);
    }

    public function test_source_without_open_tag_splits_imports_after_namespace(): void
    {
        $sample = PhpSample::fromSource("namespace App;\n\nuse Foo\\Bar;\n\nfinal class Baz {}\n");

        static::assertSame("namespace App;\n\n", $sample->prelude);
        static::assertSame("use Foo\\Bar;\n", $sample->imports);
        static::assertSame("\nfinal class Baz {}\n", $sample->body);
        static::assertSame(1, $sample->importCount);
    }
}
