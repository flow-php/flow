<?php

declare(strict_types=1);

namespace Flow\ETL\Values\Column\Physical;

use Dom\HTMLDocument;

use function assert;
use function is_object;
use function is_string;

use const LIBXML_NOERROR;

final readonly class HtmlDocumentPhysical implements Physical
{
    public function toPhysical(mixed $value): mixed
    {
        assert(is_object($value));

        /** @var \Dom\HTMLDocument $value */
        return $value->saveHtml();
    }

    public function fromPhysical(mixed $physical): mixed
    {
        assert(is_string($physical));

        return HTMLDocument::createFromString($physical, LIBXML_NOERROR);
    }

    public function fromPhysicalAll(array $physicals): array
    {
        $values = [];

        // @mago-ignore analysis:mixed-assignment
        foreach ($physicals as $physical) {
            $values[] = $physical === null ? null : $this->fromPhysical($physical);
        }

        return $values;
    }
}
