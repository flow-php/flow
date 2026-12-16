<?php

declare(strict_types=1);

namespace Flow\Parquet\ParquetFile\Schema;

use Flow\Parquet\Consts;
use Flow\Parquet\Exception\InvalidArgumentException;
use Flow\Parquet\ThriftModel\SchemaElement;

use function array_filter;
use function array_reverse;
use function array_values;
use function explode;
use function floor;
use function implode;
use function log10;
use function sprintf;

final class FlatColumn implements Column
{
    private ?string $flatPath = null;

    private ?int $maxDefinitionsLevel = null;

    private ?int $maxRepetitionsLevel = null;

    private ?self $optionalVariant = null;

    private ?NestedColumn $parent = null;

    private ?Repetitions $repetitions = null;

    public function __construct(
        private readonly string $name,
        private readonly PhysicalType $type,
        private readonly ?ConvertedType $convertedType = null,
        private readonly ?LogicalType $logicalType = null,
        private readonly ?Repetition $repetition = Repetition::OPTIONAL,
        private readonly ?int $precision = null,
        private readonly ?int $scale = null,
        private readonly ?int $typeLength = null,
    ) {
        if ($convertedType !== null && $logicalType !== null && $logicalType->convertedType() !== $convertedType) {
            throw new InvalidArgumentException(sprintf(
                'Column "%s": converted type %s contradicts logical type %s',
                $name,
                $convertedType->name,
                $logicalType->name(),
            ));
        }

        // The pairings arrow-rs 60.2 accepts, schema/types.rs:388-404.
        $annotates = match ($logicalType?->name()) {
            LogicalType::DATE => $type === PhysicalType::INT32,
            LogicalType::TIMESTAMP => $type === PhysicalType::INT64,
            LogicalType::TIME => $type
                === (
                    $logicalType->timeData()?->unit() === TimeUnit::MILLISECONDS
                        ? PhysicalType::INT32
                        : PhysicalType::INT64
                ),
            default => true,
        };

        if (!$annotates) {
            throw new InvalidArgumentException(sprintf(
                'Column "%s": cannot annotate %s from %s',
                $name,
                (string) $logicalType?->name(),
                $type->name,
            ));
        }
    }

    public static function boolean(string $name, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self($name, PhysicalType::BOOLEAN, null, null, $repetition);
    }

    public static function date(string $name, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self($name, PhysicalType::INT32, ConvertedType::DATE, LogicalType::date(), $repetition);
    }

    public static function dateTime(string $name, Repetition $repetition = Repetition::OPTIONAL): self
    {
        if (PHP_INT_MAX !== Consts::PHP_INT64_MAX) {
            throw new InvalidArgumentException(
                'PHP_INT_MAX must be equal to 9223372036854775807 to support 64-bit timestamps.',
            );
        }

        return new self(
            $name,
            PhysicalType::INT64,
            ConvertedType::TIMESTAMP_MICROS,
            LogicalType::timestamp(),
            $repetition,
        );
    }

    public static function decimal(
        string $name,
        int $precision = 10,
        int $scale = 2,
        Repetition $repetition = Repetition::OPTIONAL,
    ): self {
        if ($scale < 0 || $scale > 38) {
            throw new InvalidArgumentException('Scale must be between 0 and 38, ' . $scale . ' given.');
        }

        if ($precision < 1 || $precision > 38) {
            throw new InvalidArgumentException('Precision must be between 1 and 38, ' . $precision . ' given.');
        }

        // INT32 up to precision 9, INT64 up to 18, FIXED_LEN_BYTE_ARRAY above
        if ($precision <= 18) {
            return new self(
                $name,
                $precision <= 9 ? PhysicalType::INT32 : PhysicalType::INT64,
                ConvertedType::DECIMAL,
                LogicalType::decimal($scale, $precision),
                $repetition,
                $precision,
                $scale,
            );
        }

        // Parquet LogicalTypes.md, DECIMAL
        $byteLength = 1;

        while ((int) floor(log10(2 ** ((8 * $byteLength) - 1) - 1)) < $precision) {
            $byteLength++;
        }

        return new self(
            $name,
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            ConvertedType::DECIMAL,
            LogicalType::decimal($scale, $precision),
            $repetition,
            $precision,
            $scale,
            $byteLength,
        );
    }

    public static function double(string $name, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self($name, PhysicalType::DOUBLE, null, null, $repetition);
    }

    public static function enum(string $string, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self($string, PhysicalType::BYTE_ARRAY, ConvertedType::ENUM, LogicalType::enum(), $repetition);
    }

    public static function fixedSizeByteArray(
        string $name,
        int $length,
        Repetition $repetition = Repetition::OPTIONAL,
    ): self {
        if ($length < 1) {
            throw new InvalidArgumentException('Length must be at least 1, ' . $length . ' given.');
        }

        return new self($name, PhysicalType::FIXED_LEN_BYTE_ARRAY, null, null, $repetition, typeLength: $length);
    }

    public static function float(string $name, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self($name, PhysicalType::FLOAT, null, null, $repetition);
    }

    public static function fromThrift(SchemaElement $thrift): self
    {
        $convertedType = $thrift->converted_type === null ? null : ConvertedType::from($thrift->converted_type);
        $precision = $thrift->precision !== null ? (int) $thrift->precision : null;
        $scale = $thrift->scale !== null ? (int) $thrift->scale : null;
        $logicalType = $thrift->logicalType === null ? null : LogicalType::fromThrift($thrift->logicalType);
        $name = $thrift->name ?? throw InvalidArgumentException::missingThriftField(
            'SchemaElement',
            'name',
            'file footer',
        );

        return new self(
            $name,
            PhysicalType::from(
                $thrift->type ?? throw new InvalidArgumentException(
                    'Schema element "' . $name . '" is a leaf without a physical type',
                ),
            ),
            $convertedType,
            $logicalType
            ?? ($convertedType === null ? null : LogicalType::fromConvertedType($convertedType, $scale, $precision)),
            $thrift->repetition_type === null ? null : Repetition::from($thrift->repetition_type),
            $precision,
            $scale,
            $thrift->type_length !== null ? (int) $thrift->type_length : null,
        );
    }

    public static function int32(string $name, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self($name, PhysicalType::INT32, null, null, $repetition);
    }

    public static function int64(string $name, Repetition $repetition = Repetition::OPTIONAL): self
    {
        if (PHP_INT_MAX !== Consts::PHP_INT64_MAX) {
            throw new InvalidArgumentException(
                'PHP_INT_MAX must be equal to 9223372036854775807 to support 64-bit timestamps.',
            );
        }

        return new self($name, PhysicalType::INT64, null, null, $repetition);
    }

    public static function json(string $string, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self($string, PhysicalType::BYTE_ARRAY, ConvertedType::JSON, LogicalType::json(), $repetition);
    }

    public static function string(string $name, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self($name, PhysicalType::BYTE_ARRAY, ConvertedType::UTF8, LogicalType::string(), $repetition);
    }

    public static function time(string $name, Repetition $repetition = Repetition::OPTIONAL): self
    {
        if (PHP_INT_MAX !== Consts::PHP_INT64_MAX) {
            throw new InvalidArgumentException(
                'PHP_INT_MAX must be equal to 9223372036854775807 to support 64-bit timestamps.',
            );
        }

        return new self($name, PhysicalType::INT64, ConvertedType::TIME_MICROS, LogicalType::time(), $repetition);
    }

    public static function uuid(string $uuid, Repetition $repetition = Repetition::OPTIONAL): self
    {
        return new self(
            $uuid,
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            null,
            LogicalType::uuid(),
            $repetition,
            typeLength: 16,
        );
    }

    public function __debugInfo(): array
    {
        return [
            'name' => $this->name,
            'type' => 'flat_column',
            'flat_path' => $this->flatPath(),
            'parent' => $this->parent
                ? [
                    'name' => $this->parent->name(),
                    'flat_path' => $this->parent->flatPath(),
                ] : null,
            'physical_type' => $this->type->name,
            'logical_type' => $this->logicalType?->name(),
            'converted_type' => $this->convertedType?->name,
            'repetition' => $this->repetition?->name,
            'precision' => $this->precision,
            'scale' => $this->scale,
            'type_length' => $this->typeLength,
            'max_definitions_level' => $this->maxDefinitionsLevel(),
            'max_repetitions_level' => $this->maxRepetitionsLevel(),
        ];
    }

    public function convertedType(): ?ConvertedType
    {
        return $this->convertedType;
    }

    /**
     * @return array{type: string, optional: bool}
     */
    public function ddl(): array
    {
        $logicalType = $this->logicalType();

        return [
            'type' => $this->type()->name . ($logicalType !== null ? ' (' . $logicalType->name() . ')' : ''),
            'optional' => $this->repetition()?->value === Repetition::OPTIONAL->value,
        ];
    }

    public function flatPath(): string
    {
        if ($this->flatPath !== null) {
            return $this->flatPath;
        }

        $parent = $this->parent();

        if ($parent?->schemaRoot) {
            $this->flatPath = $this->name;

            return $this->flatPath;
        }

        $path = [$this->name];

        while ($parent) {
            $path[] = $parent->name();
            $parent = $parent->parent();

            if ($parent && $parent->schemaRoot) {
                break;
            }
        }

        $path = array_reverse($path);
        $this->flatPath = implode('.', $path);

        return $this->flatPath;
    }

    public function isList(): bool
    {
        return (
            $this->repetition === Repetition::REPEATED
            && $this->parent?->isList() !== true
            && $this->parent?->isMap() !== true
        );
    }

    public function isMap(): bool
    {
        return false;
    }

    public function isStruct(): bool
    {
        return false;
    }

    public function logicalType(): ?LogicalType
    {
        return $this->logicalType;
    }

    public function makeOptional(): self
    {
        if ($this->repetition === Repetition::OPTIONAL) {
            return $this;
        }

        if ($this->optionalVariant !== null) {
            return $this->optionalVariant;
        }

        $column = new self(
            $this->name,
            $this->type,
            $this->convertedType,
            $this->logicalType,
            Repetition::OPTIONAL,
            $this->precision,
            $this->scale,
            $this->typeLength,
        );
        $column->parent = $this->parent;
        $column->flatPath = $this->flatPath;
        $this->optionalVariant = $column;

        return $column;
    }

    public function makeRequired(): self
    {
        return new self(
            $this->name,
            $this->type,
            $this->convertedType,
            $this->logicalType,
            Repetition::REQUIRED,
            $this->precision,
            $this->scale,
            $this->typeLength,
        );
    }

    public function maxDefinitionsLevel(): int
    {
        if ($this->maxDefinitionsLevel !== null) {
            return $this->maxDefinitionsLevel;
        }

        $level = $this->repetition === Repetition::REQUIRED ? 0 : 1;

        return $this->maxDefinitionsLevel = $this->parent ? $level + $this->parent->maxDefinitionsLevel() : $level;
    }

    public function maxRepetitionsLevel(): int
    {
        if ($this->maxRepetitionsLevel !== null) {
            return $this->maxRepetitionsLevel;
        }

        $level = $this->repetition === Repetition::REPEATED ? 1 : 0;

        return $this->maxRepetitionsLevel = $this->parent ? $level + $this->parent->maxRepetitionsLevel() : $level;
    }

    public function name(): string
    {
        return $this->name;
    }

    public function parent(): ?NestedColumn
    {
        return $this->parent;
    }

    public function path(): array
    {
        return explode('.', $this->flatPath());
    }

    public function precision(): ?int
    {
        return $this->precision;
    }

    public function repetition(): ?Repetition
    {
        return $this->repetition;
    }

    public function repetitions(): Repetitions
    {
        if ($this->repetitions !== null) {
            return $this->repetitions;
        }

        $repetitions = [$this->repetition];

        $parent = $this->parent();

        while ($parent) {
            // Skip schema root
            if ($parent->parent() === null) {
                break;
            }
            $repetitions[] = $parent->repetition();
            $parent = $parent->parent();
        }

        $this->repetitions = new Repetitions(...array_reverse(array_values(array_filter($repetitions))));

        return $this->repetitions;
    }

    public function scale(): ?int
    {
        return $this->scale;
    }

    public function setParent(NestedColumn $parent): void
    {
        $this->flatPath = null;
        $this->maxDefinitionsLevel = null;
        $this->maxRepetitionsLevel = null;
        $this->parent = $parent;
    }

    public function toThrift(): SchemaElement
    {
        return new SchemaElement([
            'name' => $this->name,
            'type' => $this->type->value,
            'converted_type' => ($this->convertedType ?? $this->logicalType?->convertedType())?->value,
            'repetition_type' => $this->repetition?->value,
            'logicalType' => $this->logicalType?->toThrift(),
            'precision' => $this->precision,
            'scale' => $this->scale,
            'type_length' => $this->typeLength,
        ]);
    }

    public function type(): PhysicalType
    {
        return $this->type;
    }

    public function typeLength(): ?int
    {
        return $this->typeLength;
    }
}
