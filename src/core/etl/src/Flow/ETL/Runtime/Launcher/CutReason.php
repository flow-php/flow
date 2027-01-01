<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Launcher;

enum CutReason: string
{
    case processor = 'processor';
    case end = 'end of pipeline';
    case undescribable = 'not describable';
    case unsafe = 'per-split unsafe';
    case limit = 'limit';
    case context = 'worker context not describable';
    case loader = 'loader before a limit';
    case single = 'single-file destination';
    case raw = 'schema not derivable';
    case gather = 'merge partials';
    case ordered = 'hash shuffle before an order-sensitive step';
}
