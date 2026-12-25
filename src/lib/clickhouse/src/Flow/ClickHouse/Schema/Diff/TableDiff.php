<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema\Diff;

use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Column;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Schema\TableOptions;
use Flow\ClickHouse\Sql\Identifier;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Flow\ClickHouse\Sql\StringLiteral;
use InvalidArgumentException;

use function array_diff;
use function array_intersect;
use function array_key_exists;
use function array_keys;
use function array_map;
use function array_slice;
use function explode;
use function implode;
use function in_array;
use function preg_match;
use function preg_quote;
use function preg_replace;
use function preg_replace_callback;
use function sprintf;
use function str_contains;
use function strlen;
use function substr;
use function trim;

final readonly class TableDiff
{
    private const array COMMENTS = ['COMMENT COLUMN', 'MODIFY COMMENT'];

    private const array COLUMNS = [...self::COMMENTS, 'ADD COLUMN', 'DROP COLUMN', 'MODIFY COLUMN'];

    private const array FORMS = [
        'Buffer' => self::COLUMNS,
        'Distributed' => self::COLUMNS,
        'File' => self::COMMENTS,
        'Join' => self::COMMENTS,
        'Kafka' => self::COMMENTS,
        'Log' => self::COMMENTS,
        'Memory' => [...self::COLUMNS, 'RENAME COLUMN', 'MODIFY SETTING'],
        'Merge' => self::COLUMNS,
        'Null' => self::COLUMNS,
        'Set' => self::COMMENTS,
        'StripeLog' => self::COMMENTS,
        'TinyLog' => self::COMMENTS,
        'URL' => self::COMMENTS,
    ];

    private const array FORMS_OF_ONE_REPLICA = ['MODIFY COMMENT', 'MODIFY SETTING', 'RESET SETTING'];

    /**
     * @param list<string> $statements
     * @param array<array-key, string> $columnDrops the statements of a DROP COLUMN by the name of the column
     * @param list<string> $renamedColumns old names
     */
    private function __construct(
        public array $statements,
        public array $columnDrops,
        public array $renamedColumns,
    ) {}

    /**
     * @throws InvalidArgumentException
     * @throws SchemaException
     */
    public static function between(
        string $database,
        Table $source,
        Table $target,
        RenameStrategy $renameStrategy,
        bool $dropIfExists = false,
        string $databaseEngine = 'Atomic',
    ): self {
        $start = sprintf('ALTER TABLE %s.%s ', Identifier::name($database), Identifier::name($target->name));
        $actions = [];
        $renamedColumns = [];

        foreach (self::renames($source, $target, $renameStrategy) as $rename) {
            self::refuseKeyColumn($database, $source, $rename->removedName, 'rename it');
            self::refuseProjectionColumn(
                $database,
                $source->name,
                $source->options->projections,
                $rename->removedName,
                'rename',
            );
            $renamedColumns[] = $rename->removedName;
            $source = self::withRenamedColumn($source, $rename);
            $actions[] = sprintf(
                'RENAME COLUMN %s TO %s',
                Identifier::name($rename->removedName),
                Identifier::name($rename->addedName),
            );
        }

        self::refuseLayout($database, $source, $target);

        $drop = $dropIfExists ? 'IF EXISTS ' : '';
        $parts = [
            'INDEX' => [$source->options->indexes, $target->options->indexes],
            'CONSTRAINT' => [$source->options->checks, $target->options->checks],
            'PROJECTION' => [$source->options->projections, $target->options->projections],
        ];

        foreach ($parts as $kind => [$old, $new]) {
            foreach (array_diff($old, $new) as $part) {
                $actions[] = sprintf('DROP %s %s%s', $kind, $drop, self::nameOf($part));
            }
        }

        $changes = [];
        $place = 'FIRST';

        foreach ($target->columns as $column) {
            if ($source->hasColumn($column->name)) {
                $old = $source->column($column->name);

                if ($old->type !== $column->type) {
                    self::refuseKeyColumn($database, $source, $column->name, 'change its type');
                    self::refuseProjectionColumn(
                        $database,
                        $source->name,
                        array_intersect($source->options->projections, $target->options->projections),
                        $column->name,
                        'change the type of',
                    );
                }

                if ($old->ttl !== $column->ttl) {
                    self::refuseForms($database, $target, ['MODIFY TTL']);
                }

                $changes = [...$changes, ...ColumnDiff::between($database, $target, $old, $column)];
            } else {
                $actions[] = sprintf('ADD COLUMN %s %s', $column->toSql(), $place);
            }

            $place = 'AFTER ' . Identifier::name($column->name);
        }

        $withSettings = static fn(string $action): string => self::withSettings($target, $action);
        $actions = [...array_map($withSettings, $actions), ...$changes];
        $columnDrops = [];

        foreach ($source->columns as $column) {
            if (!$target->hasColumn($column->name)) {
                self::refuseKeyColumn($database, $source, $column->name, 'drop it');
                $drops = $withSettings(sprintf('DROP COLUMN %s%s', $drop, Identifier::name($column->name)));
                $columnDrops[$column->name] = $start . $drops;
                $actions[] = $drops;
            }
        }

        foreach ($parts as $kind => [$old, $new]) {
            foreach (array_diff($new, $old) as $part) {
                $actions[] = $withSettings(sprintf('ADD %s %s', $kind, $part));

                if ($kind !== 'CONSTRAINT') {
                    $actions[] = self::withSettings(
                        $target,
                        sprintf('MATERIALIZE %s %s', $kind, self::nameOf($part)),
                        isMutation: true,
                    );
                }
            }
        }

        $options = self::optionActions($database, $target->name, $source->options, $target->options);

        if ($target->options->isReplicated() && $databaseEngine !== 'Replicated') {
            self::refuseFormsOfOneReplica($database, $target, $options);
        }

        $actions = [...$actions, ...array_map($withSettings, $options)];
        self::refuseForms($database, $target, $actions);

        return new self(
            array_map(static fn(string $action): string => $start . $action, $actions),
            $columnDrops,
            $renamedColumns,
        );
    }

    public static function withSettings(Table $table, string $action, bool $isMutation = false): string
    {
        $settings = [
            ...($isMutation ? ['mutations_sync = 2'] : []),
            ...($table->options->isReplicated() ? ['alter_sync = 2'] : []),
        ];

        return $settings === [] ? $action : $action . ' SETTINGS ' . implode(', ', $settings);
    }

    public static function canRead(string $query, string $column): bool
    {
        return str_contains($query, '*') || self::mentions($query, $column);
    }

    public static function mentions(string $sql, string $name): bool
    {
        return preg_match(self::wordPattern($name), $sql) === 1;
    }

    private static function wordPattern(string $name): string
    {
        return sprintf(
            '/(?<![\w\x80-\xff])(?:%s|%s)(?![\w\x80-\xff])/',
            preg_quote(Identifier::name($name), '/'),
            preg_quote($name, '/'),
        );
    }

    /**
     * An index, a check and a projection start with their name.
     */
    private static function nameOf(string $part): string
    {
        $matches = [];

        return preg_match('/^(?:`(?:\\\\.|[^`\\\\])*`|[^\s(]+)/s', $part, $matches) === 1 ? $matches[0] : $part;
    }

    /**
     * @return string the first two words, for example "DROP COLUMN"
     */
    private static function formOf(string $action): string
    {
        return implode(' ', array_slice(explode(' ', $action), 0, 2));
    }

    /**
     * @throws SchemaException
     *
     * @return list<string>
     */
    private static function optionActions(
        string $database,
        string $table,
        TableOptions $source,
        TableOptions $target,
    ): array {
        $actions = [];

        if ($source->sampleBy !== $target->sampleBy) {
            $actions[] = $target->sampleBy === null ? 'REMOVE SAMPLE BY' : 'MODIFY SAMPLE BY ' . $target->sampleBy;
        }

        if ($source->ttl !== $target->ttl) {
            $actions[] = $target->ttl === null ? 'REMOVE TTL' : 'MODIFY TTL ' . $target->ttl;
        }

        $oldGranularity = StringLiteral::ofSetting($source->settings['index_granularity'] ?? 8192);
        $newGranularity = StringLiteral::ofSetting($target->settings['index_granularity'] ?? 8192);

        if ($oldGranularity !== $newGranularity) {
            throw SchemaException::indexGranularity($database, $table, $oldGranularity, $newGranularity);
        }

        foreach ($target->settings as $name => $value) {
            if (
                $name !== 'index_granularity'
                && (!array_key_exists($name, $source->settings) || $source->settings[$name] !== $value)
            ) {
                $actions[] = sprintf('MODIFY SETTING %s = %s', $name, StringLiteral::ofSetting($value));
            }
        }

        foreach (array_keys($source->settings) as $name) {
            if ($name !== 'index_granularity' && !array_key_exists($name, $target->settings)) {
                $actions[] = 'RESET SETTING ' . $name;
            }
        }

        if ($source->comment !== $target->comment) {
            $actions[] = 'MODIFY COMMENT ' . StringLiteral::of($target->comment ?? '');
        }

        return $actions;
    }

    /**
     * @param list<string> $actions
     *
     * @throws InvalidArgumentException
     * @throws SchemaException
     */
    private static function refuseFormsOfOneReplica(string $database, Table $table, array $actions): void
    {
        foreach ($actions as $action) {
            $form = self::formOf($action);

            if (in_array($form, self::FORMS_OF_ONE_REPLICA, true)) {
                throw SchemaException::replicatedTable($database, $table->name, $form);
            }
        }
    }

    /**
     * @param list<string> $actions
     *
     * @throws InvalidArgumentException
     * @throws SchemaException
     */
    private static function refuseForms(string $database, Table $table, array $actions): void
    {
        $options = $table->options->withEngine(self::textOfEngine($table->options));

        if ($options->isMergeTree()) {
            return;
        }

        $engine = explode('(', $options->engine)[0];

        foreach ($actions as $action) {
            $form = self::formOf($action);

            if (!in_array($form, self::FORMS[$engine] ?? [], true)) {
                throw SchemaException::engineWithoutForm(
                    $database,
                    $table->name,
                    $engine,
                    $form,
                    self::FORMS[$engine] ?? [],
                );
            }
        }
    }

    /**
     * @throws SchemaException
     */
    private static function refuseKeyColumn(string $database, Table $table, string $column, string $change): void
    {
        $options = $table->options;

        foreach ([...$options->orderBy, ...$options->primaryKey, $options->partitionBy, $options->sampleBy] as $key) {
            if ($key !== null && self::mentions($key, $column)) {
                throw SchemaException::columnInKey($database, $table->name, $column, $change);
            }
        }
    }

    /**
     * @throws InvalidArgumentException
     * @throws SchemaException
     */
    private static function refuseLayout(string $database, Table $source, Table $target): void
    {
        $old = $source->options;
        $new = $target->options;

        if (self::textOfEngine($old) !== self::textOfEngine($new)) {
            throw SchemaException::layoutChanged($database, $target->name, 'ENGINE', $old->engine, $new->engine);
        }

        foreach ([
            'ORDER BY' => [self::textOfKey($old->orderBy), self::textOfKey($new->orderBy)],
            'PRIMARY KEY' => [self::textOfKey($old->primaryKey), self::textOfKey($new->primaryKey)],
            'PARTITION BY' => [$old->partitionBy ?? 'none', $new->partitionBy ?? 'none'],
        ] as $part => [$from, $to]) {
            if ($from !== $to) {
                throw SchemaException::layoutChanged($database, $target->name, $part, $from, $to);
            }
        }
    }

    /**
     * @param array<string> $projections
     *
     * @throws SchemaException
     */
    private static function refuseProjectionColumn(
        string $database,
        string $table,
        array $projections,
        string $column,
        string $change,
    ): void {
        foreach ($projections as $projection) {
            $name = self::nameOf($projection);

            if (self::canRead(substr($projection, strlen($name)), $column)) {
                throw SchemaException::columnInProjection($database, $table, $column, $name, $change);
            }
        }
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return list<RenameCandidate>
     */
    private static function renames(Table $source, Table $target, RenameStrategy $renameStrategy): array
    {
        $candidates = [];

        foreach ($target->columns as $added) {
            if ($source->hasColumn($added->name)) {
                continue;
            }

            foreach ($source->columns as $removed) {
                if ($target->hasColumn($removed->name)) {
                    continue;
                }

                if (
                    $removed->type === $added->type
                    && $removed->defaultKind === $added->defaultKind
                    && $removed->defaultExpression === $added->defaultExpression
                    && $removed->codec === $added->codec
                    && $removed->ttl === $added->ttl
                ) {
                    $candidates[] = new RenameCandidate($added->name, $removed->name);
                }
            }
        }

        return $renameStrategy->resolve($candidates);
    }

    /**
     * One form for "Merge(shop, '^x')" and "Join(ANY, LEFT, id)", which the server stores as "Merge('shop', '^x')" and "Join(`ANY`, `LEFT`, `id`)".
     *
     * @throws InvalidArgumentException
     */
    private static function textOfEngine(TableOptions $options): string
    {
        $parts = [];

        if (preg_match('/^`?(\w+)`?\s*\((.*)\)$/s', $options->engine, $parts) !== 1) {
            return trim($options->engine, '`');
        }

        return (
            $parts[1]
            . '('
            . implode(', ', array_map(
                // a name inside a function such as cityHash64(id) is a column and never a text
                static fn(string $argument): string => (string) preg_replace(
                    ['/^(?:([a-zA-Z_]\w*)|`([^`\\\\]+)`|"([^"\\\\]+)")$/', '/`(\w+)`/'],
                    ["'$1$2$3'", '$1'],
                    $argument,
                ),
                new OuterLevelSplitter()->atCommas($parts[2]),
            ))
            . ')'
        );
    }

    /**
     * @param list<string> $key
     */
    private static function textOfKey(array $key): string
    {
        return $key === [] ? 'none' : '(' . implode(', ', $key) . ')';
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function withRenamedColumn(Table $table, RenameCandidate $rename): Table
    {
        // the server writes backticks only around a name that needs them
        $name = preg_match('/^[a-zA-Z_]\w*$/', $rename->addedName) === 1
            ? $rename->addedName
            : Identifier::name($rename->addedName);
        $renamed = static fn(string $text): string => (string) preg_replace_callback(
            self::wordPattern($rename->removedName),
            static fn(): string => $name,
            $text,
        );
        $renamedPart = static fn(string $part): string => (
            self::nameOf($part) . $renamed(substr($part, strlen(self::nameOf($part))))
        );
        $options = $table->options;

        return new Table(
            $table->name,
            array_map(
                static fn(Column $column): Column => new Column(
                    $column->name === $rename->removedName ? $rename->addedName : $column->name,
                    $column->type,
                    $column->defaultKind,
                    $column->defaultExpression === null ? null : $renamed($column->defaultExpression),
                    $column->comment,
                    $column->codec,
                    $column->ttl === null ? null : $renamed($column->ttl),
                    $column->position,
                ),
                $table->columns,
            ),
            new TableOptions(
                $options->engine,
                $options->orderBy,
                $options->primaryKey,
                $options->partitionBy,
                $options->sampleBy,
                $options->ttl === null ? null : $renamed($options->ttl),
                $options->settings,
                array_map($renamedPart, $options->indexes),
                array_map($renamedPart, $options->checks),
                $options->projections,
                $options->comment,
            ),
            $table->database,
        );
    }
}
