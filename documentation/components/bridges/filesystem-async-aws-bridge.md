---
package: flow-php/filesystem-async-aws-bridge
---

# Filesystem Async AWS

[PACKAGE_NAV]

With the Filesystem Async AWS Bridge, you can use S3 as a filesystem in your application. It uses the
[Async AWS SDK](https://github.com/async-aws/s3) for this.

## Installation

For the installation instructions, read the [installation page](/documentation/installation/packages/filesystem-async-aws-bridge.md).

```php
use function Flow\Filesystem\Bridge\AsyncAWS\DSL\aws_s3_filesystem;

$aws = aws_s3_filesystem($_ENV['AWS_S3_BUCKET'], [
    'region' => $_ENV['AWS_S3_REGION'],
    'accessKeyId' => $_ENV['AWS_S3_KEY'],
    'accessKeySecret' => $_ENV['AWS_S3_SECRET'],
]);

$fstab = fstab($aws);
```

The mount protocol is the URI scheme of the filesystem in the `FilesystemTable`. The default is `'aws-s3'`. To
override it, give a fourth argument, for example
`aws_s3_filesystem($bucket, $client, options: new Options(), protocol: 'warehouse')`. Use this to mount the same
bucket twice under different names, or to pick a scheme with more meaning for your application.

## Usage with Flow

To use the AWS S3 filesystem with Flow, give it to the source or sink that reads or writes the
`aws-s3://` path. Keep one instance, and give the same instance to both sides.

```php
$s3 = aws_s3_filesystem(
    $_ENV['AWS_S3_BUCKET'],
    aws_s3_client([
        'region' => $_ENV['AWS_S3_REGION'],
        'accessKeyId' => $_ENV['AWS_S3_KEY'],
        'accessKeySecret' => $_ENV['AWS_S3_SECRET'],
    ])
);

data_frame()
    ->read(from_csv(path('aws-s3://test.csv'), filesystem: $s3))
    ->write(to_parquet(path('aws-s3://test.parquet'), filesystem: $s3))
    ->run();
```

If the filesystem of a source or sink does not serve its path, the construction throws. The message names the
`filesystem:` argument.

The `FileStatus` values from `list()` and `status()` carry `size` (from S3 `Size` / `ContentLength`)
and `lastModifiedAt` (from `LastModified`). Both come directly from the S3 response. The CLI commands
`flow:filesystem:ls` and `flow:filesystem:stat` print them without an extra HEAD call.

`create()` commits the multipart upload with `If-None-Match: *`. For an existing key, it therefore throws
`FileExistsException`. A conflicting write can abort the upload. `create()` then throws `RuntimeException`, and you
call `create()` again. S3-compatible stores that ignore conditional writes do not enforce it.

## Conditional writes

[`replace()`](/documentation/components/libs/filesystem) works on AWS endpoints without an option. A custom endpoint
refuses it until you declare that the store supports `If-Match`:

```php
use function Flow\Filesystem\Bridge\AsyncAWS\DSL\aws_s3_filesystem;
use function Flow\Filesystem\Bridge\AsyncAWS\DSL\aws_s3_filesystem_options;
use function Flow\Filesystem\DSL\path;

$s3 = aws_s3_filesystem(
    $_ENV['AWS_S3_BUCKET'],
    [
        'endpoint' => 'https://s3.example.com',
        'region' => $_ENV['AWS_S3_REGION'],
        'accessKeyId' => $_ENV['AWS_S3_KEY'],
        'accessKeySecret' => $_ENV['AWS_S3_SECRET'],
    ],
    aws_s3_filesystem_options()->withConditionalWrites(),
);

$path = path('aws-s3://index.txt');
$source = $s3->readFrom($path);

$s3->replace($path, $source->version())->append($source->content() . "42\n")->close();
```

> [!WARNING]
> If you declare a store that ignores `If-Match`, updates are lost and no exception tells you.

`appendTo()` and `mv()` use the same conditions. If the object changed or was removed after `appendTo()` read it,
`FileChangedException` is thrown and the object stays as it is. On a custom endpoint without `withConditionalWrites()`,
neither the final write of `appendTo()` nor the delete of `mv()` is protected.

## Objects with `Content-Encoding: gzip`

```php
use function Flow\Filesystem\DSL\path;

$csv = gzdecode($s3->readFrom(path('aws-s3://orders.csv.gz'))->content());
```

Every read returns the stored bytes, the bytes that `size()` counts. Unpack them yourself.

- The first read of such an object sends one more `GetObject`, unless `size()` ran before.
- If the request is not signed, S3 refuses the read of such an object. Give the client credentials, also for a public
  bucket.

## HTTP limits and copies

```php
use function Flow\Filesystem\Bridge\AsyncAWS\DSL\aws_s3_filesystem;
use function Flow\Filesystem\Bridge\AsyncAWS\DSL\aws_s3_filesystem_options;

$s3 = aws_s3_filesystem(
    $_ENV['AWS_S3_BUCKET'],
    [
        'region' => $_ENV['AWS_S3_REGION'],
        'accessKeyId' => $_ENV['AWS_S3_KEY'],
        'accessKeySecret' => $_ENV['AWS_S3_SECRET'],
        'http' => ['timeout' => 30, 'max_duration' => 120, 'max_retries' => 1],
    ],
    aws_s3_filesystem_options()->withCopyPartSize(256 * 1024 * 1024),
);
```

| Key            | Default | Meaning                                                                         |
|----------------|---------|---------------------------------------------------------------------------------|
| `timeout`      | `30`    | Seconds that a connection can stay idle.                                        |
| `max_duration` | `300`   | Seconds for one call, its retries and their backoff included. 0 means no limit. |
| `max_retries`  | `3`     | Retries of a call that failed with a transport error or a retryable status.     |

The limits are part of the filesystem description, so a worker process builds the same client.

`mv()` sends one `CopyObject` up to `copy_part_size` (default 256 MiB, 5 MiB to 5 GB). Above it, `mv()` copies the
object in ranged parts of that size. The source is deleted only after the copy succeeded. A move above
`copy_part_size` does not carry object tags. If the source changed or was removed during the copy, `mv()` throws
`FileChangedException`.

## Deletes

```php
use function Flow\Filesystem\DSL\path;

$s3->rm(path('aws-s3://data'));          // 1 DeleteObjects request per 1,000 keys
$s3->rm(path('aws-s3://data/*.parquet')); // the same for a pattern
$s3->rm(path('aws-s3://data/a.csv'));     // HeadObject, then 1 DeleteObject

// a refused key: the current request finishes, no further request is sent
// Flow\Filesystem\Exception\RuntimeException:
// 3 of 1000 paths were not removed, the first is aws-s3://data/part-7.parquet: AccessDenied

// 1 DeleteObject request per key
$s3 = aws_s3_filesystem($bucket, $client, aws_s3_filesystem_options()->withBulkDelete(false));
```

Turn bulk delete off for an S3-compatible store that has no `DeleteObjects`.
