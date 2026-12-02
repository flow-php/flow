<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Integration;

use Flow\Website\Service\Documentation\Pages;
use PHPUnit\Framework\TestCase;

use function dirname;
use function sprintf;

final class GuideExamplesTest extends TestCase
{
    public function test_every_example_of_every_guide_has_code(): void
    {
        $root = dirname(__DIR__, 5) . '/content';

        foreach ((new Pages($root . '/guides'))->all() as $guide) {
            foreach ($guide->examples() as $example) {
                static::assertFileExists($root . '/examples/topics/' . $example . '/code.php', sprintf(
                    'Guide "%s" lists the example "%s", which has no code.php.',
                    $guide->path,
                    $example,
                ));
            }
        }
    }
}
