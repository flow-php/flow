<?php

declare(strict_types=1);

namespace Flow\Azure\SDK\BlobService\URLFactory;

use Flow\Azure\SDK\BlobService\Configuration;
use Flow\Azure\SDK\URLFactory;

use function array_map;
use function explode;
use function http_build_query;
use function implode;
use function rawurlencode;
use function sprintf;
use function trim;

final readonly class AzuriteURLFactory implements URLFactory
{
    public function __construct(
        private string $host = '127.0.0.1',
        private string $port = '10000',
        private bool $secure = false,
    ) {}

    public function create(Configuration $configuration, ?string $path = null, array $queryParameters = []): string
    {
        return sprintf(
            '%s://%s:%s/%s/%s%s%s',
            $this->secure ? 'https' : 'http',
            $this->host,
            $this->port,
            $configuration->account,
            $configuration->container,
            $path === null || trim($path, '/') === ''
                ? ''
                : '/' . implode('/', array_map(rawurlencode(...), explode('/', trim($path, '/')))),
            $queryParameters ? '?' . http_build_query($queryParameters) : '',
        );
    }
}
