<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Exception;

use RuntimeException;

final class TooManyRowsException extends RuntimeException
{
    public function __construct(string $query)
    {
        parent::__construct(
            'The query returned more than one row, at most one is expected. Query: '
                . QueryException::queryPreview($query),
        );
    }
}
