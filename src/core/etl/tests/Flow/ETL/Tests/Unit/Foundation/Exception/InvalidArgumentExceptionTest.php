<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Foundation\Exception;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Filesystem\Local\NativeLocalFilesystem;

use function Flow\Filesystem\DSL\path;

final class InvalidArgumentExceptionTest extends FlowTestCase
{
    public function test_named_parameters_fill_the_format_in_order(): void
    {
        static::assertSame(
            'Column "id" has 3 nulls',
            InvalidArgumentException::because('Column "%s" has %d nulls', column: 'id', nulls: 3)->getMessage(),
        );
    }

    public function test_an_empty_path_list_names_the_function_and_what_to_pass(): void
    {
        static::assertSame(
            'from_parquet() needs at least one path. Pass a path, a glob, or a non-empty list.',
            InvalidArgumentException::emptyPathList('from_parquet')->getMessage(),
        );
    }

    public function test_mixed_protocols_name_each_protocol_once_and_point_to_from_all(): void
    {
        static::assertSame(
            'from_parquet() reads one protocol per list, the list has file:// and memory://. Read each protocol with '
            . 'its own from_parquet() and combine them with from_all().',
            InvalidArgumentException::mixedProtocols('from_parquet', [
                path('/data/a.parquet'),
                path('memory://b.parquet'),
                path('/data/c.parquet'),
            ])->getMessage(),
        );
    }

    public function test_an_unsupported_path_names_the_filesystem_the_path_and_where_to_pass_another(): void
    {
        static::assertSame(
            'Filesystem Flow\Filesystem\Local\NativeLocalFilesystem serves "file://" paths, given: '
            . '"memory://orders.csv". Pass the filesystem that handles this scheme, e.g. '
            . 'from_csv($path, filesystem: aws_s3_filesystem(...)).',
            InvalidArgumentException::unsupportedPath(
                new NativeLocalFilesystem(),
                path('memory://orders.csv'),
                'from_csv',
            )->getMessage(),
        );
    }
}
