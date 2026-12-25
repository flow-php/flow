<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

use Flow\ClickHouse\Exception\MigrationException;
use Stringable;

use function ltrim;
use function preg_match;
use function strcmp;
use function strlen;

final readonly class Version implements Stringable
{
    private function __construct(
        private string $version,
    ) {}

    /**
     * @throws MigrationException
     */
    public static function fromString(string $version): self
    {
        if (preg_match('/^[a-zA-Z0-9_]{1,255}$/D', $version) !== 1) {
            throw MigrationException::invalidVersionFormat($version);
        }

        return new self($version);
    }

    public function __toString(): string
    {
        return $this->version;
    }

    public function compare(self $other): int
    {
        $isNumber = preg_match('/^\d+$/D', $this->version) === 1;

        if ($isNumber !== (preg_match('/^\d+$/D', $other->version) === 1)) {
            return $isNumber ? -1 : 1;
        }

        if (!$isNumber) {
            return strcmp($this->version, $other->version);
        }

        // a version has up to 255 digits, more than an int holds
        $digits = ltrim($this->version, '0');
        $otherDigits = ltrim($other->version, '0');

        return (
            strlen($digits) <=> strlen($otherDigits) ?: strcmp($digits, $otherDigits) ?: strcmp(
                $this->version,
                $other->version,
            )
        );
    }

    public function equals(self $other): bool
    {
        return $this->version === $other->version;
    }

    public function isAfter(self $other): bool
    {
        return $this->compare($other) > 0;
    }
}
