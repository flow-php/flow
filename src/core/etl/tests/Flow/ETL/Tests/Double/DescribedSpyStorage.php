<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Cardinality;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Flow\Filesystem\Path;
use Generator;
use SensitiveParameter;

use function array_keys;
use function count;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function max;

final class DescribedSpyStorage implements RowsStorage, Describable
{
    /**
     * @var array<string, true>
     */
    public array $appended = [];

    /**
     * @var array<string, true>
     */
    public array $live = [];

    public int $peak = 0;

    /**
     * @var list<string>
     */
    public array $removedDuringLaunch = [];

    public ?OutOfOrderLauncher $watched = null;

    public function __construct(
        private readonly FilesystemRowsStorage $inner,
    ) {}

    /**
     * @param int<1, max> $batchSize
     */
    public static function over(Path $root, int $batchSize): self
    {
        return new self(new FilesystemRowsStorage(native_local_filesystem(), $root, new PhpBackend(), $batchSize));
    }

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(FilesystemRowsStorage::fromDescription($data, $rebuild));
    }

    public function append(string $key, Rows $rows): void
    {
        $this->appended[$key] = true;
        $this->inner->append($key, $rows);
    }

    public function close(string $key): void
    {
        $this->inner->close($key);
    }

    public function describe(): ?Description
    {
        return $this->inner->describe();
    }

    public function get(string $key): Generator
    {
        $this->live[$key] = true;
        $this->peak = max($this->peak, count($this->live));

        yield from $this->inner->get($key);
    }

    /**
     * @return list<string>
     */
    public function liveBuckets(): array
    {
        return array_keys($this->live);
    }

    public function has(string $key): bool
    {
        return $this->inner->has($key);
    }

    public function remove(string $key): void
    {
        if ($this->watched !== null && !$this->watched->destroyed) {
            $this->removedDuringLaunch[] = $key;
        }

        unset($this->live[$key]);
        $this->inner->remove($key);
    }

    public function rows(string $key): Cardinality
    {
        return $this->inner->rows($key);
    }

    public function schema(string $key): ?Schema
    {
        return $this->inner->schema($key);
    }
}
