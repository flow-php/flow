<?php

declare(strict_types=1);

namespace Flow\Parquet\Exception;

use InvalidArgumentException as BaseInvalidArgumentException;

use function sprintf;

final class InvalidArgumentException extends BaseInvalidArgumentException
{
    public static function missingThriftField(string $struct, string $field, string $where): self
    {
        return new self(sprintf('Parquet %s has no required field "%s", the %s is corrupt', $struct, $field, $where));
    }
}
