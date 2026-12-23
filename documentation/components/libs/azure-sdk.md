---
package: flow-php/azure-sdk
---

# Azure SDK

[PACKAGE_NAV]

[TOC]

A small Azure SDK for PHP without dependencies.

## Installation

For the installation instructions, read the [installation page](/documentation/installation/packages/azure-sdk.md).

> [!NOTE]  
> The Azure SDK does not include an http client or factories, so you must install them yourself.
> The example below uses the `php-http/discovery` package to find the factories in the existing dependencies of your project.
> Use these links to find implementations of the client and the factories:

- [Http Client](https://packagist.org/providers/psr/http-client-implementation)
- [Http Factories](https://packagist.org/providers/psr/http-factory-implementation)

> [!TIP]
> For all SDK features, install this package:
> `composer require flow-php/monolog-http-bridge`. It normalizes the request/response objects in the log context.

> [!WARNING]
> This implementation does not cover the full Azure SDK. It implements only the Storage services.
> You can contribute to the project and add more services.

## Usage

The minimum configuration for the SDK is the account name and the account key.

```php
<?php

use function Flow\Azure\SDK\DSL\azure_blob_service;
use function Flow\Azure\SDK\DSL\azure_blob_service_config;
use function Flow\Azure\SDK\DSL\azure_shared_key_authorization_factory;

$sdk = azure_blob_service(
    azure_blob_service_config($account, $container),
    azure_shared_key_authorization_factory($account, $accountKey),
);
```

#### Advanced

The library does not depend on a specific http client implementation. It uses [php-http/discovery](https://packagist.org/packages/php-http/discovery)
to find the factories for the http client and the request/response objects. For full control over this library,
initialize it like this:

```php
<?php

use function Flow\Azure\SDK\DSL\azure_blob_service;
use function Flow\Azure\SDK\DSL\azure_blob_service_config;
use function Flow\Azure\SDK\DSL\azure_http_factory;
use function Flow\Azure\SDK\DSL\azure_shared_key_authorization_factory;
use function Flow\Azure\SDK\DSL\azure_url_factory;
use Http\Discovery\Psr17Factory;
use Http\Discovery\Psr18Client;
use Psr\Log\NullLogger;

$sdk = azure_blob_service(
    azure_blob_service_config($account, $container),
    azure_shared_key_authorization_factory($account, $accountKey),
    new Psr18Client(),
    azure_http_factory(request_factory: new Psr17Factory(), stream_factory: new Psr17Factory()),
    azure_url_factory(),
    new NullLogger(),
);
```

If you use Guzzle, create it with `new Client(['decode_content' => false])`. Otherwise `getBlob()` throws for a blob
with `Content-Encoding: gzip`, because Guzzle unpacks the body.

## Copy from another blob

```php
<?php

$sdk->copyBlob('staging/a.parquet', 'final/a.parquet');

$sdk->putBlockBlobBlockFromBlob('final/big.parquet', $blockId, 'staging/big.parquet', 0, 268435455);
```

Both calls sign the source with a read-only SAS for that one blob, valid for 15 minutes. `copyBlob()` is synchronous.
It throws for a copy that is not finished and for a source above 256 MiB. For a larger source, copy ranges with
`putBlockBlobBlockFromBlob()` and commit them with `putBlockBlobBlockList()`.

## Conditional requests

`putBlockBlob()`, `putBlockBlobBlockList()` and `copyBlob()` return the ETag of the blob that they wrote.
`BlobProperties::etag()` and `BlobContent::etag()` give the ETag of the blob that you read, or `null` when the answer
has none.

```php
<?php

use Flow\Azure\SDK\BlobService\CopyBlob\CopyBlobOptions;
use Flow\Azure\SDK\BlobService\DeleteBlob\DeleteBlobOptions;
use Flow\Azure\SDK\BlobService\GetBlob\GetBlobOptions;
use Flow\Azure\SDK\BlobService\PutBlockBlob\PutBlockBlobOptions;

$etag = $sdk->putBlockBlob('a.txt', 'one', 3);

$sdk->getBlob('a.txt', (new GetBlobOptions())->withIfMatch($etag))->content();
$sdk->copyBlob('a.txt', 'b.txt', (new CopyBlobOptions())->withSourceIfMatch($etag));

$new = $sdk->putBlockBlob('a.txt', 'two', 3, (new PutBlockBlobOptions())->withIfMatch($etag));
$sdk->deleteBlob('a.txt', (new DeleteBlobOptions())->withIfMatch($new));
```

If the blob has another ETag, the service answers 412 and the call throws `AzureException`. `withIfMatch()` is also on
`GetBlobPropertiesOptions` and `PutBlockBlobBlockListOptions`. `withSourceIfMatch()` is also on
`PutBlockBlobBlockOptions`, for `putBlockBlobBlockFromBlob()`.

## Blob properties

```php
<?php

use Flow\Azure\SDK\BlobService\PutBlockBlob\PutBlockBlobOptions;

$sdk->putBlockBlob(
    'orders.csv',
    $csv,
    strlen($csv),
    (new PutBlockBlobOptions())
        ->withContentType('text/csv')
        ->withContentEncoding('identity')
        ->withContentLanguage('en')
        ->withCacheControl('no-cache')
        ->withContentDisposition('attachment')
        ->withMetadata(['origin' => 'export']),
);
```

`PutBlockBlobBlockListOptions` has the same methods. A write without them resets the properties of an existing blob.
