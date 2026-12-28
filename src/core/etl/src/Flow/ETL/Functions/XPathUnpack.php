<?php

declare(strict_types=1);

namespace Flow\ETL\Functions;

use DOMXPath;
use Exception;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\EvaluationException;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\Evaluation\ResultColumn;
use Flow\ETL\Functions\ScalarFunction\UnpackResults;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Column\Column;
use Flow\ETL\Values\Rows;
use Flow\Types\Type;
use SensitiveParameter;

use function array_is_list;
use function array_keys;
use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final class XPathUnpack implements ScalarFunction, UnpackResults
{
    use ScalarFunctionChain;

    /**
     * @param array<array-key, string> $paths XPath by column name
     */
    public function __construct(
        private readonly ScalarFunction $node,
        private readonly array $paths,
    ) {
        // an empty array is a list too
        if (array_is_list($paths)) {
            throw new InvalidArgumentException('xpathUnpack() requires at least one path, keyed by its column name');
        }
    }

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(
            $rebuild->of($data['node'] ?? null, ScalarFunction::class),
            type_map(type_string(), type_string())->assert($data['paths'] ?? null),
        );
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, ['node' => $this->node, 'paths' => $this->paths]);
    }

    /**
     * @return list<ScalarFunction>
     */
    public function children(): array
    {
        return [$this->node];
    }

    public function eval(Rows $rows, Backend $backend): Column
    {
        $documents = new Parameter($this->node)->asDocuments($rows, $backend);
        $results = [];
        $i = 0;

        try {
            foreach ($documents as $i => $document) {
                if ($document === null) {
                    throw new InvalidArgumentException('xpathUnpack() requires non-null DOMNode value');
                }

                $xpath = new DOMXPath($document);
                $values = [];

                foreach ($this->paths as $name => $path) {
                    $matches = $xpath->query($path);
                    $values[$name] = $matches === false ? null : $matches->item(0)?->nodeValue;
                }

                $results[] = $values;
            }
        } catch (Exception $e) {
            throw EvaluationException::at($i, $e);
        }

        return new ResultColumn($backend)->of($this, $results);
    }

    /**
     * @return Type<mixed>
     */
    public function returns(): Type
    {
        $elements = [];

        foreach (array_keys($this->paths) as $name) {
            $elements[$name] = structure_element($name, type_optional(type_string()));
        }

        return type_structure($elements);
    }

    /**
     * @param list<FunctionTree> $children
     */
    public function withChildren(array $children): static
    {
        /** @var list<ScalarFunction> $children */
        return new self($children[0], $this->paths);
    }
}
