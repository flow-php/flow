<?php

declare(strict_types=1);

namespace Flow\Azure\SDK\BlobService\CopyBlob;

use Flow\Azure\SDK\BlobService;
use Flow\Azure\SDK\BlobService\DeleteBlob\DeleteSnapshots;
use Flow\Azure\SDK\BlobService\DeleteBlob\DeleteType;
use Flow\Azure\SDK\EndpointOptions;

final class CopyBlobOptions implements EndpointOptions
{
    private string $userAgentHeader = 'flow-php/azure-sdk';

    private ?DeleteSnapshots $deleteSnapshots = null;

    private ?DeleteType $deleteType = null;

    private ?string $sourceIfMatch = null;

    private ?string $leaseId = null;

    private ?string $requestId = null;

    private ?string $snapshot = null;

    private ?int $timeoutSeconds = null;

    private string $version = BlobService::VERSION;

    private ?string $versionId = null;

    /**
     * @return array<string, string>
     */
    public function toHeaders(): array
    {
        $headers = [];
        $headers['x-ms-version'] = $this->version;
        $headers['User-Agent'] = $this->userAgentHeader();

        if ($this->requestId !== null) {
            $headers['x-ms-client-request-id'] = $this->requestId;
        }

        if ($this->leaseId !== null) {
            $headers['x-ms-lease-id'] = $this->leaseId;
        }

        if ($this->snapshot === null) {
            if ($this->deleteSnapshots !== null) {
                $headers['x-ms-delete-snapshots'] = $this->deleteSnapshots->value;
            }
        }

        if ($this->sourceIfMatch !== null) {
            $headers['x-ms-source-if-match'] = $this->sourceIfMatch;
        }

        return $headers;
    }

    /**
     * @return array<string, int|string>
     */
    public function toURIParameters(): array
    {
        $uriParameters = [];

        if ($this->versionId !== null) {
            $uriParameters['versionId'] = $this->versionId;
        }

        if ($this->timeoutSeconds !== null) {
            $uriParameters['timeout'] = $this->timeoutSeconds;
        }

        if ($this->snapshot !== null) {
            $uriParameters['snapshot'] = $this->snapshot;
        }

        if ($this->deleteType !== null) {
            $uriParameters['deleteType'] = $this->deleteType->value;
        }

        return $uriParameters;
    }

    public function withDeleteSnapshots(DeleteSnapshots $deleteSnapshots): self
    {
        $this->deleteSnapshots = $deleteSnapshots;

        return $this;
    }

    public function withDeleteType(DeleteType $deleteType): self
    {
        $this->deleteType = $deleteType;

        return $this;
    }

    public function withSourceIfMatch(string $sourceIfMatch): self
    {
        $this->sourceIfMatch = $sourceIfMatch;

        return $this;
    }

    public function withLeaseId(string $leaseId): self
    {
        $this->leaseId = $leaseId;

        return $this;
    }

    public function withRequestId(string $requestId): self
    {
        $this->requestId = $requestId;

        return $this;
    }

    public function withSnapshot(string $snapshot): self
    {
        $this->snapshot = $snapshot;

        return $this;
    }

    public function withTimeoutSeconds(int $timeoutSeconds): self
    {
        $this->timeoutSeconds = $timeoutSeconds;

        return $this;
    }

    public function withVersion(string $version): self
    {
        $this->version = $version;

        return $this;
    }

    public function withVersionId(string $versionId): self
    {
        $this->versionId = $versionId;

        return $this;
    }

    public function userAgentHeader(): string
    {
        return $this->userAgentHeader;
    }

    public function withUserAgent(string $userAgentHeader): void
    {
        $this->userAgentHeader = $userAgentHeader;
    }
}
