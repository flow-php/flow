<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Double\Shape;

enum SaveMode: string
{
    case Append = 'append';
    case Overwrite = 'overwrite';
}
