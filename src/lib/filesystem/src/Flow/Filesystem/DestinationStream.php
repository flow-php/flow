<?php

declare(strict_types=1);

namespace Flow\Filesystem;

use Flow\Filesystem\Exception\RuntimeException;

interface DestinationStream extends Stream
{
    public function append(string $data): self;

    /**
     * @param resource $resource
     */
    public function fromResource($resource): self;

    /**
     * @return non-empty-string the version that close() wrote
     *
     * @throws RuntimeException before close(), or when this stream has no version
     */
    public function version(): string;
}
