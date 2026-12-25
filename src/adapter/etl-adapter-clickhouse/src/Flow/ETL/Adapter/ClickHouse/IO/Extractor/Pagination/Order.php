<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination;

enum Order: string
{
    case ASC = 'ASC';
    case DESC = 'DESC';

    public function comparison(): string
    {
        return match ($this) {
            self::ASC => '>',
            self::DESC => '<',
        };
    }
}
