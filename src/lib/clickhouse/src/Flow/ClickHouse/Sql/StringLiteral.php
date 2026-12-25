<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Sql;

use function array_flip;
use function is_float;
use function is_string;
use function sprintf;
use function strtr;
use function substr;

final readonly class StringLiteral
{
    public const array ESCAPES = [
        '\\' => '\\\\',
        "\x08" => '\b',
        "\f" => '\f',
        "\n" => '\n',
        "\r" => '\r',
        "\t" => '\t',
        "\0" => '\0',
    ];

    public static function of(string $text): string
    {
        return "'" . strtr($text, self::ESCAPES + ["'" => "\\'"]) . "'";
    }

    public static function ofSetting(float|int|string $value): string
    {
        return match (true) {
            is_string($value) => self::of($value),
            is_float($value) => sprintf('%.*H', -1, $value),
            default => (string) $value,
        };
    }

    public static function textOf(string $literal): string
    {
        return strtr(substr($literal, 1, -1), array_flip(self::ESCAPES) + ["\\'" => "'"]);
    }
}
