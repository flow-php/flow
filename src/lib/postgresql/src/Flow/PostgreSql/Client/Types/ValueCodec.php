<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types;

use Flow\Types\Type;

interface ValueCodec extends ValueConverter
{
    /**
     * @return Type<mixed>
     */
    public function flowType(): Type;

    public function fromDatabase(string $value): mixed;
}
