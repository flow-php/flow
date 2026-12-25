<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use InvalidArgumentException;

use function sprintf;

use const CURL_HTTP_VERSION_1_1;
use const CURLOPT_CAINFO;
use const CURLOPT_CONNECTTIMEOUT_MS;
use const CURLOPT_ENCODING;
use const CURLOPT_HTTP_VERSION;
use const CURLOPT_HTTPHEADER;
use const CURLOPT_POST;
use const CURLOPT_POSTFIELDS;
use const CURLOPT_PROXY;
use const CURLOPT_SSL_VERIFYHOST;
use const CURLOPT_SSL_VERIFYPEER;
use const CURLOPT_SSLCERT;
use const CURLOPT_SSLKEY;
use const CURLOPT_TCP_KEEPALIVE;
use const CURLOPT_TIMEOUT_MS;
use const CURLOPT_URL;

final class CurlOptions
{
    private ?string $caInfoPath = null;

    private bool $compression = false;

    private int $connectTimeoutMs = 5_000;

    private ?string $proxy = null;

    private ?string $sslCertPath = null;

    private ?string $sslKeyPath = null;

    private bool $sslVerifyHost = true;

    private bool $sslVerifyPeer = true;

    private int $timeoutMs = 0;

    public function connectTimeoutMs(): int
    {
        return $this->connectTimeoutMs;
    }

    public function timeoutMs(): int
    {
        return $this->timeoutMs;
    }

    /**
     * @param list<string> $headers "Name: value"
     *
     * @return array<int, mixed>
     */
    public function toCurlOptions(string $url, string $body, array $headers): array
    {
        $curlOptions = [
            CURLOPT_URL => $url,
            CURLOPT_POST => true,
            CURLOPT_POSTFIELDS => $body,
            CURLOPT_HTTPHEADER => $headers,
            // curl reports a cut response only for chunks or a length, which HTTP/1.0 does not guarantee
            CURLOPT_HTTP_VERSION => CURL_HTTP_VERSION_1_1,
            CURLOPT_TCP_KEEPALIVE => true,
            CURLOPT_CONNECTTIMEOUT_MS => $this->connectTimeoutMs,
            CURLOPT_TIMEOUT_MS => $this->timeoutMs,
            CURLOPT_SSL_VERIFYPEER => $this->sslVerifyPeer,
            CURLOPT_SSL_VERIFYHOST => $this->sslVerifyHost ? 2 : 0,
        ];

        if ($this->sslCertPath !== null) {
            $curlOptions[CURLOPT_SSLCERT] = $this->sslCertPath;
        }

        if ($this->sslKeyPath !== null) {
            $curlOptions[CURLOPT_SSLKEY] = $this->sslKeyPath;
        }

        if ($this->caInfoPath !== null) {
            $curlOptions[CURLOPT_CAINFO] = $this->caInfoPath;
        }

        if ($this->proxy !== null) {
            $curlOptions[CURLOPT_PROXY] = $this->proxy;
        }

        if ($this->compression) {
            $curlOptions[CURLOPT_ENCODING] = '';
        }

        return $curlOptions;
    }

    public function withCaInfo(string $caInfoPath): self
    {
        $this->caInfoPath = $caInfoPath;

        return $this;
    }

    public function withCompression(bool $enabled = true): self
    {
        $this->compression = $enabled;

        return $this;
    }

    /**
     * @throws InvalidArgumentException
     */
    public function withConnectTimeout(int $milliseconds): self
    {
        if ($milliseconds < 0) {
            throw new InvalidArgumentException(sprintf(
                'The connect timeout is %d ms, and it cannot be negative. Pass milliseconds, for example 5000 for 5 seconds, or 0 for the default of curl.',
                $milliseconds,
            ));
        }

        $this->connectTimeoutMs = $milliseconds;

        return $this;
    }

    public function withProxy(string $proxy): self
    {
        $this->proxy = $proxy;

        return $this;
    }

    public function withSslCertificate(string $certPath, ?string $keyPath = null): self
    {
        $this->sslCertPath = $certPath;
        $this->sslKeyPath = $keyPath;

        return $this;
    }

    public function withSslVerification(bool $verifyPeer, bool $verifyHost = true): self
    {
        $this->sslVerifyPeer = $verifyPeer;
        $this->sslVerifyHost = $verifyHost;

        return $this;
    }

    /**
     * @throws InvalidArgumentException
     */
    public function withTimeout(int $milliseconds): self
    {
        if ($milliseconds < 0) {
            throw new InvalidArgumentException(sprintf(
                'The timeout is %d ms, and it cannot be negative. Pass milliseconds, for example 5000 for 5 seconds, or 0 for no limit.',
                $milliseconds,
            ));
        }

        $this->timeoutMs = $milliseconds;

        return $this;
    }
}
