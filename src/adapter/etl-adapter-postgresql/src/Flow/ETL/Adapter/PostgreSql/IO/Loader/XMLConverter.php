<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\IO\Loader;

use DOMDocument;
use DOMElement;
use Flow\PostgreSql\Client\Types\Converter\StringConverter;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueType;

final readonly class XMLConverter implements ValueConverter
{
    public function __construct(
        private StringConverter $stringConverter = new StringConverter(),
    ) {}

    public function supportedTypeNames(): array
    {
        return [ValueType::XML->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null) {
            return null;
        }

        if ($value instanceof DOMDocument) {
            return $value->saveXML() ?: null;
        }

        if ($value instanceof DOMElement) {
            return $value->ownerDocument?->saveXML($value) ?: null;
        }

        return $this->stringConverter->toDatabase($value);
    }
}
