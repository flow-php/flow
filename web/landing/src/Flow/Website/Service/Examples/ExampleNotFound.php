<?php

declare(strict_types=1);

namespace Flow\Website\Service\Examples;

use RuntimeException;

use function sprintf;

final class ExampleNotFound extends RuntimeException
{
    public static function example(string $topic, string $example): self
    {
        return new self(sprintf('Example "%s/%s" does not exist.', $topic, $example));
    }

    public static function option(string $topic, string $example, string $option): self
    {
        return new self(sprintf('Option "%s/%s/%s" does not exist.', $topic, $example, $option));
    }

    public static function topic(string $topic): self
    {
        return new self(sprintf('Topic "%s" does not exist.', $topic));
    }
}
