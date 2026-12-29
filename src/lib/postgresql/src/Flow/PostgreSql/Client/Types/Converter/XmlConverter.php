<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types\Converter;

use Dom\XMLDocument;
use DOMDocument;
use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\Client\Types\ValueType;
use Flow\Types\Type;

use function Flow\Types\DSL\type_xml;

final readonly class XmlConverter implements ValueConverter
{
    public function __construct(
        private ValueConverters $converters,
    ) {}

    public function supportedTypeNames(): array
    {
        return [ValueType::XML->typeName()];
    }

    public function toDatabase(mixed $value): ?string
    {
        return $this->converters->forTypeName('text')->toDatabase($value);
    }

    public function fromDatabase(string $value): string
    {
        return $value;
    }

    /**
     * @return Type<DOMDocument|XMLDocument>
     */
    public function flowType(): Type
    {
        return type_xml();
    }

    public function keepsText(): bool
    {
        return true;
    }
}
