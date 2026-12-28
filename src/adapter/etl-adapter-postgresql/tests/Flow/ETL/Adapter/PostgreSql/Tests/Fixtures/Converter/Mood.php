<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Fixtures\Converter;

enum Mood: string
{
    case HAPPY = 'happy';
    case SAD = 'sad';
}
