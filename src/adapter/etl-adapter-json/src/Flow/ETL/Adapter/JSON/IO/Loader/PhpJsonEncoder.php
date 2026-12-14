<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\JSON\IO\Loader;

use DateTimeInterface;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Values\Column\Column;
use Flow\ETL\Values\Column\TextValues;
use Flow\ETL\Values\Rows;
use Flow\Types\Type;
use Flow\Types\Type\RoundTripPrecision;
use JsonException;

use function array_combine;
use function array_fill;
use function array_map;
use function count;
use function implode;
use function json_encode;
use function json_last_error_msg;

use const JSON_THROW_ON_ERROR;

final class PhpJsonEncoder implements JsonEncoder
{
    private readonly TextValues $text;

    public function __construct(
        public readonly int $flags = JSON_THROW_ON_ERROR,
        public readonly string $dateTimeFormat = DateTimeInterface::ATOM,
        public readonly string $dateFormat = 'Y-m-d',
    ) {
        $this->text = new TextValues($dateTimeFormat, $dateFormat);
    }

    public function encode(Rows $rows, string $separator): string
    {
        $count = $rows->count();

        if ($count < 1) {
            return '';
        }

        $names = [];
        $columns = [];

        foreach ($rows->schema()->definitions() as $definition) {
            $names[] = $definition->name();
            $columns[] = $this->text->of($definition->type(), $rows->column($definition->name())->physicals());
        }

        if ($columns === []) {
            $values = array_fill(0, $count, []);
        } elseif (count($columns) === 1) {
            $values = array_map(static fn(mixed $value): array => [$value], $columns[0]);
        } else {
            /** @var list<list<mixed>> $values */
            $values = array_map(null, ...$columns);
        }

        $documents = [];
        $precision = new RoundTripPrecision();
        $precision->force();

        try {
            foreach ($values as $row) {
                $documents[] = $this->json((object) array_combine($names, $row));
            }
        } finally {
            $precision->restore();
        }

        return implode($separator, $documents);
    }

    // called by name from flow_php RustJsonEncoder::encode(), pinned by phpt 082
    /**
     * @param Type<mixed> $type
     *
     * @return list<string> the JSON text of every cell
     */
    public function fragments(Type $type, Column $column): array
    {
        $fragments = [];
        $precision = new RoundTripPrecision();
        $precision->force();

        try {
            // @mago-ignore analysis:mixed-assignment
            foreach ($this->text->of($type, $column->physicals()) as $value) {
                $fragments[] = $this->json($value);
            }
        } finally {
            $precision->restore();
        }

        return $fragments;
    }

    private function json(mixed $value): string
    {
        try {
            $json = json_encode($value, $this->flags);
        } catch (JsonException $e) {
            throw new RuntimeException('Failed to encode JSON: ' . $e->getMessage(), 0, $e);
        }

        if ($json === false) {
            throw new RuntimeException('Failed to encode JSON: ' . json_last_error_msg());
        }

        return $json;
    }
}
