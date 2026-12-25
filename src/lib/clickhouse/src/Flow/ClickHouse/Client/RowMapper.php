<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use Flow\ClickHouse\Client\RowMapper\Context;
use Flow\ClickHouse\Exception\MappingException;
use Flow\ClickHouse\Exception\TypeMappingException;

/**
 * @template-covariant T
 */
interface RowMapper
{
    /**
     * @param array<string, mixed> $row
     *
     * @throws MappingException
     * @throws TypeMappingException
     *
     * @return T
     */
    public function map(array $row, Context $context): mixed;
}
