<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Diff;

use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Column;
use Flow\ClickHouse\Schema\DefaultKind;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Sql\Identifier;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Flow\ClickHouse\Sql\StringLiteral;
use InvalidArgumentException;

use function array_diff;
use function count;
use function in_array;
use function preg_match;
use function sprintf;
use function str_contains;
use function substr_count;

final readonly class ColumnDiff
{
    private const array STORED = [null, DefaultKind::DEFAULT, DefaultKind::MATERIALIZED];

    /**
     * @param Column $source with the name of the target
     *
     * @throws InvalidArgumentException
     * @throws SchemaException
     *
     * @return list<string> the statements without ALTER TABLE and the table
     */
    public static function between(string $database, Table $table, Column $source, Column $target): array
    {
        $isTypeChanged = $source->type !== $target->type;
        $isDefaultChanged =
            $source->defaultKind !== $target->defaultKind || $source->defaultExpression !== $target->defaultExpression;
        $isMergeTree = $table->options->isMergeTree();

        if ($isDefaultChanged) {
            self::refuseLostValues($database, $table->name, $source, $target);
        }

        if ($isTypeChanged && !self::holds($source->type, $target->type)) {
            throw SchemaException::columnType($database, $table->name, $target->name, $source->type, $target->type);
        }

        // an old part without the column computes its values on read, from the default and the type of that time
        $isZeroChanged =
            $isTypeChanged
            && (
                substr_count($source->type, 'Nullable(') !== substr_count($target->type, 'Nullable(')
                || str_contains($target->type, 'Enum')
            );

        if (
            $isZeroChanged
            && $table->options->engine === 'Memory'
            && in_array($source->defaultKind, self::STORED, true)
        ) {
            throw SchemaException::columnTypeInMemory(
                $database,
                $table->name,
                $target->name,
                $source->type,
                $target->type,
            );
        }

        $name = Identifier::name($target->name);
        $materialize = TableDiff::withSettings($table, 'MATERIALIZE COLUMN ' . $name, isMutation: true);
        $isExpressionReplaced =
            $isDefaultChanged
            && $source->defaultKind === DefaultKind::MATERIALIZED
            && $target->defaultKind === DefaultKind::MATERIALIZED;
        $actions = [];

        if ($isMergeTree && $source->defaultKind === null && ($isDefaultChanged || $isZeroChanged)) {
            $actions[] = TableDiff::withSettings($table, sprintf(
                'MODIFY COLUMN %s %s DEFAULT defaultValueOfTypeName(%s)',
                $name,
                $source->type,
                StringLiteral::of($source->type),
            ));
            $actions[] = $materialize;

            if ($target->defaultKind === null) {
                $actions[] = TableDiff::withSettings($table, sprintf('MODIFY COLUMN %s REMOVE DEFAULT', $name));
            }
        } elseif (
            $isMergeTree
            && in_array($source->defaultKind, [DefaultKind::DEFAULT, DefaultKind::MATERIALIZED], true)
            && ($isDefaultChanged || $isTypeChanged)
            && !$isExpressionReplaced
        ) {
            $actions[] = $materialize;
        }

        if ($isTypeChanged) {
            $actions[] = TableDiff::withSettings(
                $table,
                sprintf('MODIFY COLUMN %s %s', $name, $target->type),
                isMutation: true,
            );
        }

        if ($isDefaultChanged) {
            $actions[] = TableDiff::withSettings(
                $table,
                $target->defaultKind === null
                    ? sprintf('MODIFY COLUMN %s REMOVE %s', $name, $source->defaultKind->value ?? '')
                    : 'MODIFY COLUMN '
                    . new Column(
                        $target->name,
                        $target->type,
                        $target->defaultKind,
                        $target->defaultExpression,
                    )->toSql(),
            );
        }

        if ($isMergeTree && $isExpressionReplaced) {
            $actions[] = $materialize;
        }

        if ($source->codec !== $target->codec) {
            $actions[] = TableDiff::withSettings(
                $table,
                $target->codec === null
                    ? sprintf('MODIFY COLUMN %s REMOVE CODEC', $name)
                    : sprintf('MODIFY COLUMN %s CODEC(%s)', $name, $target->codec),
            );
        }

        if ($source->ttl !== $target->ttl) {
            $actions[] = TableDiff::withSettings(
                $table,
                $target->ttl === null
                    ? sprintf('MODIFY COLUMN %s REMOVE TTL', $name)
                    : sprintf('MODIFY COLUMN %s %s TTL %s', $name, $target->type, $target->ttl),
            );
        }

        if ($source->comment !== $target->comment) {
            $comment = StringLiteral::of($target->comment ?? '');
            // COMMENT COLUMN changes one replica only
            $actions[] = $table->options->isReplicated()
                ? TableDiff::withSettings($table, sprintf(
                    'MODIFY COLUMN %s %s COMMENT %s',
                    $name,
                    $target->type,
                    $comment,
                ))
                : sprintf('COMMENT COLUMN %s %s', $name, $comment);
        }

        return $actions;
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function holds(string $source, string $target): bool
    {
        if (
            $source === $target
            || $target === 'Nullable(' . $source . ')'
            || $target === 'LowCardinality(' . $source . ')'
            || $source === 'LowCardinality(' . $target . ')'
            || ($source === 'Float32' && $target === 'Float64')
        ) {
            return true;
        }

        $from = [];
        $to = [];

        if (
            preg_match('/^(U?)Int(\d+)$/', $source, $from) === 1
            && preg_match('/^(U?)Int(\d+)$/', $target, $to) === 1
        ) {
            return (int) $from[2] < (int) $to[2] && ($from[1] === 'U' || $to[1] === '');
        }

        $splitter = new OuterLevelSplitter();
        $sourceType = $splitter->nameAndArguments($source);
        $targetType = $splitter->nameAndArguments($target);

        if ($sourceType === null || $targetType === null) {
            return false;
        }

        ['name' => $sourceName, 'arguments' => $sourceText] = $sourceType;
        ['name' => $targetName, 'arguments' => $targetText] = $targetType;

        if ($sourceText === null || $targetText === null) {
            return false;
        }

        $sourceParts = $splitter->atCommas($sourceText);
        $targetParts = $splitter->atCommas($targetText);

        return match ([$sourceName, $targetName]) {
            ['Array', 'Array'], ['Nullable', 'Nullable'] => self::holds($sourceText, $targetText),
            // no digit is lost before the point and after it
            ['Decimal', 'Decimal'] => (int) $sourceParts[1] <= (int) $targetParts[1]
                && ((int) $sourceParts[0] - (int) $sourceParts[1]) <= ((int) $targetParts[0] - (int) $targetParts[1]),
            ['Enum8', 'Enum8'], ['Enum8', 'Enum16'], ['Enum16', 'Enum16'] => array_diff($sourceParts, $targetParts)
                === [],
            ['LowCardinality', 'LowCardinality'] => $targetText === 'Nullable(' . $sourceText . ')',
            ['Map', 'Map'] => $sourceParts[0] === $targetParts[0] && self::holds($sourceParts[1], $targetParts[1]),
            ['Tuple', 'Tuple'] => self::holdsFields($sourceParts, $targetParts),
            default => false,
        };
    }

    /**
     * @param list<string> $source
     * @param list<string> $target
     *
     * @throws InvalidArgumentException
     */
    private static function holdsFields(array $source, array $target): bool
    {
        if (count($source) !== count($target)) {
            return false;
        }

        $splitter = new OuterLevelSplitter();

        foreach ($source as $index => $field) {
            $from = $splitter->tupleElement($field);
            $to = $splitter->tupleElement($target[$index]);

            if ($from['name'] !== $to['name'] || !self::holds($from['type'], $to['type'])) {
                return false;
            }
        }

        return true;
    }

    /**
     * @throws SchemaException
     */
    private static function refuseLostValues(string $database, string $table, Column $source, Column $target): void
    {
        if ($source->defaultKind === DefaultKind::EPHEMERAL && $target->defaultKind === null) {
            throw SchemaException::ephemeralToPlain($database, $table, $target->name);
        }

        $isStored = in_array($source->defaultKind, self::STORED, true);

        if (
            $isStored !== in_array($target->defaultKind, self::STORED, true)
            && ($isStored || $source->defaultKind === DefaultKind::ALIAS)
        ) {
            throw SchemaException::columnKind(
                $database,
                $table,
                $target->name,
                $source->defaultKind->value ?? 'a plain column',
                $target->defaultKind->value ?? 'a plain column',
            );
        }
    }
}
