<?php

declare(strict_types=1);

namespace Thrift\Exception;

use RuntimeException;

final class TProtocolException extends RuntimeException
{
    public const INVALID_DATA = 1;

    public const DEPTH_LIMIT = 6;
}
