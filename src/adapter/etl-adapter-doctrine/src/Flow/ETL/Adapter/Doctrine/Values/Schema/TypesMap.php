<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Doctrine\Values\Schema;

use Doctrine\DBAL\Types\Types;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Values\Schema;
use Flow\Types\Type as FlowType;
use Flow\Types\Type\Logical\DateTimeType;
use Flow\Types\Type\Logical\DateType;
use Flow\Types\Type\Logical\HTMLElementType;
use Flow\Types\Type\Logical\HTMLType;
use Flow\Types\Type\Logical\JsonType;
use Flow\Types\Type\Logical\ListType;
use Flow\Types\Type\Logical\MapType;
use Flow\Types\Type\Logical\NumericStringType;
use Flow\Types\Type\Logical\StructureType;
use Flow\Types\Type\Logical\TimeType;
use Flow\Types\Type\Logical\TimeZoneType;
use Flow\Types\Type\Logical\UuidType;
use Flow\Types\Type\Logical\XMLElementType;
use Flow\Types\Type\Logical\XMLType;
use Flow\Types\Type\Native\BooleanType;
use Flow\Types\Type\Native\EnumType;
use Flow\Types\Type\Native\FloatType;
use Flow\Types\Type\Native\IntegerType;
use Flow\Types\Type\Native\StringType;
use InvalidArgumentException as BaseInvalidArgumentException;

use function array_key_exists;
use function count;
use function is_a;
use function sprintf;

final class TypesMap
{
    /**
     * @var array<string, class-string<FlowType<mixed>>>
     */
    public const array DBAL_TYPES = [
        Types::STRING => StringType::class,
        Types::TEXT => StringType::class,
        Types::INTEGER => IntegerType::class,
        Types::BIGINT => IntegerType::class,
        Types::SMALLINT => IntegerType::class,
        Types::FLOAT => FloatType::class,
        Types::SMALLFLOAT => FloatType::class,
        Types::BOOLEAN => BooleanType::class,
        'date' => DateType::class,
        Types::DATE_IMMUTABLE => DateType::class,
        Types::TIME_IMMUTABLE => TimeType::class,
        'time' => TimeType::class,
        Types::DATETIME_IMMUTABLE => DateTimeType::class,
        Types::DATETIMETZ_IMMUTABLE => DateTimeType::class,
        'datetimetz' => DateTimeType::class,
        'datetime' => DateTimeType::class,
        Types::GUID => UuidType::class,
        Types::JSON => JsonType::class,
        Types::BLOB => StringType::class,
        Types::DECIMAL => NumericStringType::class,
    ];

    /**
     * @var array<class-string<FlowType<mixed>>, non-empty-string>
     */
    public const array FLOW_TYPES = [
        StringType::class => Types::STRING,
        IntegerType::class => Types::INTEGER,
        FloatType::class => Types::FLOAT,
        NumericStringType::class => Types::DECIMAL,
        BooleanType::class => Types::BOOLEAN,
        DateType::class => Types::DATE_IMMUTABLE,
        TimeType::class => Types::TIME_IMMUTABLE,
        DateTimeType::class => Types::DATETIME_IMMUTABLE,
        UuidType::class => Types::GUID,
        TimeZoneType::class => Types::STRING,
        JsonType::class => Types::JSON,
        XMLType::class => Types::STRING,
        XMLElementType::class => Types::STRING,
        HTMLType::class => Types::STRING,
        HTMLElementType::class => Types::STRING,
        EnumType::class => Types::STRING,
        ListType::class => Types::JSON,
        MapType::class => Types::JSON,
        StructureType::class => Types::JSON,
    ];

    /**
     * @var array<class-string<FlowType<mixed>>, non-empty-string>
     */
    private array $map;

    /**
     * @param array<string, string> $map
     */
    public function __construct(array $map)
    {
        foreach ($map as $flowType => $dbalType) {
            if (!is_a($flowType, FlowType::class, true)) {
                throw new InvalidArgumentException(sprintf('"%s" is not a valid type.', $flowType));
            }

            if ($dbalType === '') {
                throw new InvalidArgumentException(sprintf(
                    'Doctrine DBAL type name for "%s" must be a non-empty string.',
                    $flowType,
                ));
            }
        }

        if (!count($map)) {
            $this->map = self::FLOW_TYPES;
        } else {
            /** @var array<class-string<FlowType<mixed>>, non-empty-string> $map */
            $this->map = $map;
        }
    }

    /**
     * @return array<string, non-empty-string> Column name => DBAL type name
     */
    public function flowSchemaTypes(Schema $schema): array
    {
        $types = [];

        foreach ($schema->definitions() as $definition) {
            $types[$definition->name()] = $this->toDbalType($definition->type()::class);
        }

        return $types;
    }

    /**
     * @param class-string<FlowType<mixed>> $flowType
     *
     * @return non-empty-string
     */
    public function toDbalType(string $flowType): string
    {
        if (!array_key_exists($flowType, $this->map)) {
            throw new BaseInvalidArgumentException(sprintf('"%s" is not a valid type.', $flowType));
        }

        return $this->map[$flowType];
    }

    /**
     * @param string $dbalType
     *
     * @return FlowType<mixed>
     */
    public function toFlowType(string $dbalType): FlowType
    {
        if (!array_key_exists($dbalType, self::DBAL_TYPES)) {
            throw new BaseInvalidArgumentException(sprintf('"%s" is not a valid Doctrine DBAL type.', $dbalType));
        }

        $type = self::DBAL_TYPES[$dbalType];

        // @mago-expect analysis:unsafe-instantiation
        return new $type();
    }
}
