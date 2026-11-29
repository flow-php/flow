<?php

declare(strict_types=1);

namespace Flow\ETL\Foundation\Clock;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Stringable;

use function abs;
use function hrtime;
use function intdiv;
use function rtrim;
use function sprintf;
use function str_pad;

use const STR_PAD_LEFT;

final readonly class HighResolutionTime implements Stringable
{
    /**
     * @param int $seconds
     * @param int $nanoseconds
     */
    public function __construct(
        public int $seconds,
        public int $nanoseconds,
    ) {}

    public static function now(): self
    {
        $timeParts = hrtime(as_number: false);

        return new self($timeParts[0], $timeParts[1]);
    }

    public function __toString(): string
    {
        return $this->toString();
    }

    public function diff(self $other): self
    {
        $diffSeconds = $other->seconds - $this->seconds;
        $diffNanoseconds = $other->nanoseconds - $this->nanoseconds;

        // Adjust for negative nanoseconds
        if ($diffNanoseconds < 0) {
            $diffNanoseconds += 1_000_000_000;
            $diffSeconds--;
        }

        return new self($diffSeconds, $diffNanoseconds);
    }

    /**
     * @return array<int>
     */
    public function toArray(): array
    {
        return [$this->seconds, $this->nanoseconds];
    }

    public function toNanoseconds(): int
    {
        return ($this->seconds * 1_000_000_000) + $this->nanoseconds;
    }

    public function toSeconds(): float
    {
        return $this->seconds + ($this->nanoseconds / 1_000_000_000);
    }

    public function toString(int $precision = 9): string
    {
        if ($precision < 0 || $precision > 9) {
            throw new InvalidArgumentException(sprintf('Precision must be between 0 and 9, got %d.', $precision));
        }

        $unit = 10 ** (9 - $precision);
        $scale = 10 ** $precision;
        $total = $this->toNanoseconds();
        $rounded = intdiv(abs($total) + intdiv($unit, 2), $unit);
        $fraction = rtrim(str_pad((string) ($rounded % $scale), $precision, '0', STR_PAD_LEFT), '0');

        return (
            ($total < 0 && $rounded > 0 ? '-' : '')
            . intdiv($rounded, $scale)
            . ($fraction === '' ? '' : '.' . $fraction)
            . 's'
        );
    }
}
