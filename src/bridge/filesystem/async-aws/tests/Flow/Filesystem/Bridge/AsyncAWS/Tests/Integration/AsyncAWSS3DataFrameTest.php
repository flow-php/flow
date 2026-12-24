<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\AsyncAWS\Tests\Integration;

use function Flow\ETL\Adapter\JSON\from_json;
use function Flow\ETL\Adapter\JSON\from_json_lines;
use function Flow\ETL\Adapter\JSON\to_json;
use function Flow\ETL\Adapter\JSON\to_json_lines;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\from_array;
use function Flow\Filesystem\Bridge\AsyncAWS\DSL\aws_s3_filesystem;
use function Flow\Filesystem\DSL\path;

final class AsyncAWSS3DataFrameTest extends AsyncAWSS3TestCase
{
    public function test_json_lines_written_to_s3_are_read_back(): void
    {
        $filesystem = aws_s3_filesystem($this->bucket(), $this->s3Client());

        data_frame()
            ->read(from_array([['id' => 1]]))
            ->write(to_json_lines(path('aws-s3://orders.jsonl'), filesystem: $filesystem))
            ->run();

        static::assertSame(
            1,
            data_frame()->read(from_json_lines(path('aws-s3://orders.jsonl'), filesystem: $filesystem))->count(),
        );
    }

    public function test_json_written_to_s3_is_read_back(): void
    {
        $filesystem = aws_s3_filesystem($this->bucket(), $this->s3Client());

        data_frame()
            ->read(from_array([['id' => 1]]))
            ->write(to_json(path('aws-s3://orders.json'), filesystem: $filesystem))
            ->run();

        static::assertSame(
            1,
            data_frame()->read(from_json(path('aws-s3://orders.json'), filesystem: $filesystem))->count(),
        );
    }
}
