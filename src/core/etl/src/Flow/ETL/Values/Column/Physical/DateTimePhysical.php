<?php

declare(strict_types=1);

namespace Flow\ETL\Values\Column\Physical;

use DateTimeImmutable;
use DateTimeInterface;
use DateTimeZone;
use Flow\Types\Exception\CastingException;

use function assert;
use function Flow\Types\DSL\type_datetime;
use function intdiv;
use function is_int;

final readonly class DateTimePhysical implements Physical
{
    public function __construct(
        private DateTimeZone $zone,
    ) {}

    public function toPhysical(mixed $value): mixed
    {
        assert($value instanceof DateTimeInterface);

        $us = ($value->getTimestamp() * 1_000_000) + (int) $value->format('u');

        // an i64 overflow of the multiplication or the addition yields a float at runtime
        // @mago-ignore analysis:impossible-condition,redundant-type-comparison
        if (!is_int($us)) {
            throw new CastingException(
                $value,
                type_datetime(),
                reason: 'outside the microsecond range of a datetime column',
            );
        }

        return $us;
    }

    public function fromPhysical(mixed $physical): mixed
    {
        assert(is_int($physical));

        $seconds = intdiv($physical, 1_000_000);
        $micros = $physical % 1_000_000;

        if ($micros < 0) {
            $micros += 1_000_000;
            $seconds--;
        }

        return DateTimeImmutable::createFromTimestamp($seconds)->setMicrosecond($micros)->setTimezone($this->zone);
    }

    public function fromPhysicalAll(array $physicals): array
    {
        $values = [];

        // @mago-ignore analysis:mixed-assignment
        foreach ($physicals as $physical) {
            if ($physical === null) {
                $values[] = null;

                continue;
            }

            assert(is_int($physical));

            $seconds = intdiv($physical, 1_000_000);
            $micros = $physical % 1_000_000;

            if ($micros < 0) {
                $micros += 1_000_000;
                $seconds--;
            }

            $values[] = DateTimeImmutable::createFromTimestamp($seconds)
                ->setMicrosecond($micros)
                ->setTimezone($this->zone);
        }

        return $values;
    }
}
