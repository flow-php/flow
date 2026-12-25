<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Generator;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\CatalogProvider;
use Flow\ClickHouse\Schema\Database;
use Flow\ClickHouse\Schema\Diff\CatalogComparator;
use Flow\ClickHouse\Schema\MaterializedView;
use Flow\ClickHouse\Schema\SqlFunction;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Schema\View;
use InvalidArgumentException;

use function array_column;
use function array_filter;
use function array_map;
use function array_values;
use function in_array;

final readonly class DiffMigrationGenerator
{
    public function __construct(
        private CatalogProvider $sourceCatalog,
        private CatalogProvider $targetCatalog,
        private CatalogComparator $comparator,
        private MigrationGenerator $generator,
        private bool $generateRollback = true,
        private bool $dropIfExists = false,
    ) {}

    /**
     * @param null|bool $dropIfExists null: as the generator was created
     *
     * @throws InvalidArgumentException
     * @throws MigrationException
     * @throws QueryException
     * @throws SchemaException when a change has no safe statement
     */
    public function generate(
        ?string $name = null,
        bool $allowEmpty = false,
        bool $fromEmptySchema = false,
        ?bool $dropIfExists = null,
    ): GeneratedMigration {
        $dropIfExists ??= $this->dropIfExists;
        $target = $this->targetCatalog->get();
        $source = $fromEmptySchema ? self::withoutObjects($target) : $this->sourceCatalog->get();
        $statements = [
            ...($fromEmptySchema ? self::missingDatabases($target) : []),
            ...$this->comparator->compare($source, $target, $dropIfExists)->generate(),
        ];

        if ($statements === [] && !$allowEmpty) {
            throw MigrationException::noChangesDetected();
        }

        return $this->generator->generateSchemaMigration($name, $statements, match (true) {
            !$this->generateRollback => null,
            $fromEmptySchema => self::drops($target, $dropIfExists),
            default => $this->wayBack($source, $target, $dropIfExists),
        });
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return list<string> the views before the tables that they read
     */
    private static function drops(Catalog $catalog, bool $dropIfExists): array
    {
        $views = [];
        $tables = [];

        foreach ($catalog->all() as $database) {
            $views = [...$views, ...$database->materializedViews, ...$database->views];
            $tables = [...$tables, ...$database->tables];
        }

        return [
            ...array_map(static fn(MaterializedView|Table|View $object): string => $dropIfExists
                ? $object->toDropSqlIfExists()
                : $object->toDropSql(), [...$views, ...$tables]),
            ...array_map(
                static fn(SqlFunction $function): string => $function->toDropSqlIfExists(),
                $catalog->functions(),
            ),
        ];
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return list<string>
     */
    private static function missingDatabases(Catalog $catalog): array
    {
        return array_map(static fn(Database $database): string => $database->toSqlIfNotExists(), $catalog->all());
    }

    /**
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return null|list<string> null when a change has no safe way back
     */
    private function wayBack(Catalog $source, Catalog $target, bool $dropIfExists): ?array
    {
        $names = array_column($target->functions(), 'name');
        // no diff drops the other functions, so to create them on the way back would fail
        $functions = array_values(array_filter($source->functions(), static fn(SqlFunction $function): bool => in_array(
            $function->name,
            $names,
            true,
        )));

        try {
            $statements = $this->comparator
                ->compare($target, new Catalog($source->all(), $functions, $source->unmanaged), $dropIfExists)
                ->generate();
        } catch (SchemaException) {
            return null;
        }

        $present = array_column($functions, 'name');

        foreach ($target->functions() as $function) {
            if (!in_array($function->name, $present, true)) {
                $statements[] = $function->toDropSqlIfExists();
            }
        }

        return $statements;
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function withoutObjects(Catalog $catalog): Catalog
    {
        return new Catalog(array_map(
            static fn(Database $database): Database => new Database($database->name),
            $catalog->all(),
        ));
    }
}
