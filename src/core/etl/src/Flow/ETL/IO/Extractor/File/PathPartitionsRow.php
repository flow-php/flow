<?php

declare(strict_types=1);

namespace Flow\ETL\IO\Extractor\File;

use Flow\ETL\Values\Schema;
use Flow\ETL\Values\Schema\Definition\MapDefinition;
use Flow\ETL\Values\Schema\Definition\StringDefinition;
use Flow\Filesystem\FileStatus;

use function array_column;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;

final readonly class PathPartitionsRow implements ListedFileRow
{
    public function row(FileStatus $status): array
    {
        return [
            'path' => $status->path->uri(),
            'partitions' => array_column($status->path->partitions()->toArray(), 'value', 'name'),
        ];
    }

    public function schema(): Schema
    {
        return new Schema(
            new StringDefinition('path'),
            new MapDefinition('partitions', type_map(type_string(), type_string())),
        );
    }
}
