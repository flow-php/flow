<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\AsyncAWS\Tests\Mother;

use AsyncAws\S3\S3Client;
use RuntimeException;
use Symfony\Component\HttpClient\MockHttpClient;
use Symfony\Component\HttpClient\Response\MockResponse;

use function array_key_exists;
use function basename;
use function count;
use function explode;
use function Flow\Types\DSL\type_string;
use function htmlspecialchars;
use function implode;
use function in_array;
use function ltrim;
use function max;
use function parse_str;
use function parse_url;
use function preg_match;
use function rtrim;
use function str_contains;
use function str_repeat;
use function str_starts_with;
use function stripos;
use function strlen;
use function substr;
use function trim;

use const ENT_XML1;
use const PHP_URL_PATH;
use const PHP_URL_QUERY;

final class S3ClientMother
{
    public const string ERROR_XML = '<?xml version="1.0" encoding="UTF-8"?><Error><Code>InternalError</Code><Message>We encountered an internal error.</Message><RequestId>r</RequestId></Error>';

    /**
     * @param array<string, array{int, array<string, string>, 2?: string}> $answers "Operation" answers every such request, "Operation#n" its n-th request only
     * @param list<string> $calls receives "Operation" per request: HeadObject, ListObjectsV2, DeleteObject, DeleteObjects
     */
    public static function answering(array $answers, array &$calls): S3Client
    {
        /** @var array<string, int> $counts */
        $counts = [];

        return new S3Client(
            ['region' => 'eu-west-1', 'accessKeyId' => 'k', 'accessKeySecret' => 's', 'endpoint' => 'http://s3.test'],
            null,
            new MockHttpClient(static function (string $method, string $url) use (
                $answers,
                &$calls,
                &$counts,
            ): MockResponse {
                $query = [];
                parse_str((string) parse_url($url, PHP_URL_QUERY), $query);

                $name = match (true) {
                    $method === 'HEAD' => 'HeadObject',
                    $method === 'GET' && ($query['list-type'] ?? null) === '2' => 'ListObjectsV2',
                    $method === 'DELETE' => 'DeleteObject',
                    $method === 'POST' && array_key_exists('delete', $query) => 'DeleteObjects',
                    default => 'Unexpected ' . $method . ' ' . $url,
                };
                $counts[$name] = ($counts[$name] ?? 0) + 1;
                $calls[] = $name;

                $answer = $answers[$name . '#' . $counts[$name]] ?? $answers[$name] ?? [500, [], ''];

                return new MockResponse($answer[2] ?? '', [
                    'http_code' => $answer[0],
                    'response_headers' => $answer[1],
                ]);
            }),
        );
    }

    /**
     * @param array<string, array{int, array<string, string>, 2?: string}> $answers "Operation" answers every such request, "Operation#n" its n-th request only
     * @param list<string> $calls receives "Operation key condition" per request, e.g. "DeleteObject src if-match="v1"", and the response-content-encoding override
     */
    public static function conditional(
        array $answers,
        array &$calls,
        int $sourceSize = 1024,
        ?string $endpoint = 'https://s3.eu-west-1.amazonaws.com',
    ): S3Client {
        /** @var array<string, int> $counts */
        $counts = [];
        $configuration = [
            'region' => 'eu-west-1',
            'accessKeyId' => 'k',
            'accessKeySecret' => 's',
            'pathStyleEndpoint' => 'true',
        ];

        return new S3Client(
            $endpoint === null ? $configuration : [...$configuration, 'endpoint' => $endpoint],
            null,
            new MockHttpClient(
                /**
                 * @param array{normalized_headers: array<string, list<string>>, ...} $options
                 */
                static function (string $method, string $url, array $options) use (
                    $answers,
                    $sourceSize,
                    &$calls,
                    &$counts,
                ): MockResponse {
                    $query = [];
                    parse_str((string) parse_url($url, PHP_URL_QUERY), $query);
                    $headers = $options['normalized_headers'];
                    $copySource = array_key_exists('x-amz-copy-source', $headers);
                    $condition = '';

                    foreach (['if-match', 'if-none-match', 'x-amz-copy-source-if-match'] as $header) {
                        if (array_key_exists($header, $headers)) {
                            $condition .= ' ' . $header . '=' . trim(substr($headers[$header][0], strlen($header) + 1));
                        }
                    }

                    if (array_key_exists('response-content-encoding', $query)) {
                        $condition .=
                            ' response-content-encoding=' . type_string()->assert($query['response-content-encoding']);
                    }

                    $name = match (true) {
                        $method === 'HEAD' => 'HeadObject',
                        $method === 'PUT' && $copySource && array_key_exists('uploadId', $query) => 'UploadPartCopy',
                        $method === 'PUT' && $copySource => 'CopyObject',
                        $method === 'PUT' => 'UploadPart',
                        $method === 'POST' && array_key_exists('uploads', $query) => 'CreateMultipartUpload',
                        $method === 'POST' => 'CompleteMultipartUpload',
                        $method === 'DELETE' && array_key_exists('uploadId', $query) => 'AbortMultipartUpload',
                        $method === 'DELETE' => 'DeleteObject',
                        default => 'GetObject',
                    };
                    $counts[$name] = ($counts[$name] ?? 0) + 1;
                    $calls[] = $name . ' ' . basename((string) parse_url($url, PHP_URL_PATH)) . $condition;

                    $answer =
                        $answers[$name . '#' . $counts[$name]]
                        ?? $answers[$name]
                        ?? match ($name) {
                            'HeadObject' => [200, ['content-length' => (string) $sourceSize, 'etag' => '"v1"']],
                            'GetObject' => [206, ['etag' => '"v1"'], 'abc'],
                            'UploadPartCopy' => [200, [], '<CopyPartResult><ETag>"p"</ETag></CopyPartResult>'],
                            'CopyObject' => [200, [], '<CopyObjectResult><ETag>"copied"</ETag></CopyObjectResult>'],
                            'UploadPart' => [200, ['etag' => '"u"']],
                            'CreateMultipartUpload' => [
                                200,
                                [],
                                '<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>',
                            ],
                            'CompleteMultipartUpload' => [
                                200,
                                [],
                                '<CompleteMultipartUploadResult><ETag>"copied"</ETag></CompleteMultipartUploadResult>',
                            ],
                            default => [204, []],
                        };

                    return new MockResponse($answer[2] ?? '', [
                        'http_code' => $answer[0],
                        'response_headers' => $answer[1],
                    ]);
                },
            ),
        );
    }

    /**
     * @param list<string> $calls receives "Operation key range" per request, e.g. "UploadPartCopy dst.bin bytes=0-5242879"
     */
    public static function copying(int $sourceSize, array &$calls): S3Client
    {
        return self::copyingAnswering($sourceSize, '', new MockResponse(), $calls);
    }

    /**
     * @param list<string> $copySources receives the x-amz-copy-source header of each CopyObject and UploadPartCopy request
     */
    public static function copyingWithSources(int $sourceSize, array &$copySources): S3Client
    {
        return new S3Client(
            ['region' => 'eu-west-1', 'accessKeyId' => 'k', 'accessKeySecret' => 's', 'endpoint' => 'http://s3.test'],
            null,
            new MockHttpClient(
                /**
                 * @param array{normalized_headers: array<string, list<string>>, ...} $options
                 */
                static function (string $method, string $url, array $options) use (
                    $sourceSize,
                    &$copySources,
                ): MockResponse {
                    $query = [];
                    parse_str((string) parse_url($url, PHP_URL_QUERY), $query);
                    $headers = $options['normalized_headers'];

                    if (array_key_exists('x-amz-copy-source', $headers)) {
                        $copySources[] = trim(substr($headers['x-amz-copy-source'][0], strlen('x-amz-copy-source:')));
                    }

                    return match (true) {
                        $method === 'HEAD' => new MockResponse('', [
                            'response_headers' => ['content-length' => (string) $sourceSize],
                        ]),
                        $method === 'PUT' && array_key_exists('uploadId', $query) => new MockResponse(
                            '<CopyPartResult><ETag>"p"</ETag></CopyPartResult>',
                        ),
                        $method === 'PUT' => new MockResponse('<CopyObjectResult><ETag>"c"</ETag></CopyObjectResult>'),
                        $method === 'POST' && array_key_exists('uploads', $query) => new MockResponse(
                            '<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>',
                        ),
                        $method === 'POST' => new MockResponse(
                            '<CompleteMultipartUploadResult><ETag>"m-2"</ETag></CompleteMultipartUploadResult>',
                        ),
                        default => new MockResponse('', ['http_code' => 204]),
                    };
                },
            ),
        );
    }

    /**
     * @param string $operation "Operation" answers on every such request, "Operation#n" on its n-th request only
     * @param list<string> $calls receives "Operation key range" per request
     */
    public static function copyingAnswering(
        int $sourceSize,
        string $operation,
        MockResponse $answer,
        array &$calls,
    ): S3Client {
        /** @var array<string, int> $counts */
        $counts = [];

        return new S3Client(
            ['region' => 'eu-west-1', 'accessKeyId' => 'k', 'accessKeySecret' => 's', 'endpoint' => 'http://s3.test'],
            null,
            new MockHttpClient(
                /**
                 * @param array{normalized_headers: array<string, list<string>>, ...} $options
                 */
                static function (string $method, string $url, array $options) use (
                    $sourceSize,
                    $operation,
                    $answer,
                    &$calls,
                    &$counts,
                ): MockResponse {
                    $query = [];
                    parse_str((string) parse_url($url, PHP_URL_QUERY), $query);
                    $headers = $options['normalized_headers'];
                    $copySource = array_key_exists('x-amz-copy-source', $headers);
                    $range = '';

                    foreach (['x-amz-copy-source-range', 'range'] as $rangeHeader) {
                        if (array_key_exists($rangeHeader, $headers)) {
                            $range = trim(substr($headers[$rangeHeader][0], strlen($rangeHeader) + 1));
                        }
                    }

                    $name = match (true) {
                        $method === 'HEAD' => 'HeadObject',
                        $method === 'PUT' && $copySource && array_key_exists('uploadId', $query) => 'UploadPartCopy',
                        $method === 'PUT' && $copySource => 'CopyObject',
                        $method === 'PUT' => 'UploadPart',
                        $method === 'POST' && array_key_exists('uploads', $query) => 'CreateMultipartUpload',
                        $method === 'POST' => 'CompleteMultipartUpload',
                        $method === 'DELETE' && array_key_exists('uploadId', $query) => 'AbortMultipartUpload',
                        $method === 'DELETE' => 'DeleteObject',
                        default => 'GetObject',
                    };
                    $counts[$name] = ($counts[$name] ?? 0) + 1;
                    $calls[] = rtrim($name . ' ' . ltrim((string) parse_url($url, PHP_URL_PATH), '/') . ' ' . $range);

                    if ($operation === $name || $operation === $name . '#' . $counts[$name]) {
                        return $answer;
                    }

                    $matches = [];

                    return match ($name) {
                        'HeadObject' => new MockResponse('', [
                            'response_headers' => ['content-length' => (string) $sourceSize],
                        ]),
                        'UploadPartCopy' => new MockResponse('<CopyPartResult><ETag>"p"</ETag></CopyPartResult>'),
                        'CopyObject' => new MockResponse('<CopyObjectResult><ETag>"c"</ETag></CopyObjectResult>'),
                        'UploadPart' => new MockResponse('', ['response_headers' => ['etag' => '"u"']]),
                        'CreateMultipartUpload' => new MockResponse(
                            '<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>',
                        ),
                        'CompleteMultipartUpload' => new MockResponse(
                            '<CompleteMultipartUploadResult><ETag>"m-2"</ETag></CompleteMultipartUploadResult>',
                        ),
                        'AbortMultipartUpload', 'DeleteObject' => new MockResponse('', ['http_code' => 204]),
                        default => new MockResponse(
                            preg_match('/bytes=(\d+)-(\d+)/', $range, $matches) === 1
                                ? str_repeat('x', max(0, (int) $matches[2] - (int) $matches[1] + 1))
                                : str_repeat('x', max(0, $sourceSize)),
                            ['http_code' => $range === '' ? 200 : 206],
                        ),
                    };
                },
            ),
        );
    }

    /**
     * @param array<string, string> $headHeaders answered by HeadObject next to content-length
     * @param array<string, string> $uploadHeaders receives the object attribute headers of CreateMultipartUpload
     */
    public static function copyingObjectWith(int $sourceSize, array $headHeaders, array &$uploadHeaders): S3Client
    {
        return new S3Client(
            ['region' => 'eu-west-1', 'accessKeyId' => 'k', 'accessKeySecret' => 's', 'endpoint' => 'http://s3.test'],
            null,
            new MockHttpClient(
                /**
                 * @param array{normalized_headers: array<string, list<string>>, ...} $options
                 */
                static function (string $method, string $url, array $options) use (
                    $sourceSize,
                    $headHeaders,
                    &$uploadHeaders,
                ): MockResponse {
                    $query = [];
                    parse_str((string) parse_url($url, PHP_URL_QUERY), $query);

                    if ($method === 'HEAD') {
                        return new MockResponse('', [
                            'response_headers' => [...$headHeaders, 'content-length' => (string) $sourceSize],
                        ]);
                    }

                    if ($method === 'POST' && array_key_exists('uploads', $query)) {
                        foreach ($options['normalized_headers'] as $name => $values) {
                            if (
                                in_array(
                                    $name,
                                    [
                                        'content-type',
                                        'content-encoding',
                                        'cache-control',
                                        'content-disposition',
                                        'content-language',
                                    ],
                                    true,
                                )
                                || str_starts_with($name, 'x-amz-meta-')
                            ) {
                                $uploadHeaders[$name] = trim(substr($values[0], strlen($name) + 1));
                            }
                        }

                        return new MockResponse(
                            '<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>',
                        );
                    }

                    if ($method === 'PUT') {
                        return new MockResponse('<CopyPartResult><ETag>"p"</ETag></CopyPartResult>');
                    }

                    return new MockResponse(
                        '<CompleteMultipartUploadResult><ETag>"m-1"</ETag></CompleteMultipartUploadResult>',
                    );
                },
            ),
        );
    }

    /**
     * @param string $operation "CopyObject", "UploadPartCopy" or "CompleteMultipartUpload"
     * @param list<string> $calls
     */
    public static function copyingWithErrorXmlOn(int $sourceSize, string $operation, array &$calls): S3Client
    {
        return self::copyingAnswering($sourceSize, $operation, new MockResponse(self::ERROR_XML), $calls);
    }

    /**
     * @param string $operation "UploadPartCopy#2" or "CompleteMultipartUpload"
     * @param list<string> $calls
     */
    public static function copyingWithStatusOn(int $sourceSize, string $operation, int $status, array &$calls): S3Client
    {
        return self::copyingAnswering(
            $sourceSize,
            $operation,
            new MockResponse(self::ERROR_XML, ['http_code' => $status]),
            $calls,
        );
    }

    /**
     * @return array{int, array<string, string>, string}
     */
    public static function refusal(int $status, string $code): array
    {
        return [$status, [], '<Error><Code>' . $code . '</Code><Message>' . $code . '</Message></Error>'];
    }

    public static function deleteResult(string ...$failedKeyCodes): string
    {
        $errors = [];

        foreach ($failedKeyCodes as $failedKeyCode) {
            [$key, $code] = explode(':', $failedKeyCode, 2);
            $errors[] =
                '<Error><Key>'
                . htmlspecialchars($key, ENT_XML1)
                . '</Key><Code>'
                . $code
                . '</Code><Message>'
                . $code
                . '</Message></Error>';
        }

        return (
            '<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            . implode('', $errors)
            . '</DeleteResult>'
        );
    }

    public static function listing(string ...$keys): string
    {
        $contents = [];

        foreach ($keys as $key) {
            $contents[] =
                '<Contents><Key>'
                . htmlspecialchars($key, ENT_XML1)
                . '</Key>'
                . '<LastModified>2026-11-18T12:00:00.000Z</LastModified><Size>1</Size></Contents>';
        }

        return (
            '<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            . '<Name>bucket</Name><KeyCount>'
            . count($keys)
            . '</KeyCount><IsTruncated>false</IsTruncated>'
            . implode('', $contents)
            . '</ListBucketResult>'
        );
    }

    public static function serving(string $content): S3Client
    {
        return new S3Client(
            ['region' => 'eu-west-1', 'accessKeyId' => 'k', 'accessKeySecret' => 's', 'endpoint' => 'http://s3.test'],
            null,
            new MockHttpClient(
                /**
                 * @param array{headers: list<string>, ...} $options
                 */
                static function (string $method, string $url, array $options) use ($content): MockResponse {
                    if ($method === 'HEAD') {
                        return new MockResponse('', [
                            'http_code' => 200,
                            'response_headers' => ['content-length' => (string) strlen($content)],
                        ]);
                    }

                    $range = '';
                    $matches = [];

                    foreach ($options['headers'] as $header) {
                        if (stripos($header, 'range:') === 0) {
                            $range = trim(substr($header, 6));
                        }
                    }

                    preg_match('/bytes=(\d+)-(\d*)/', $range, $matches);
                    $start = (int) $matches[1];

                    return new MockResponse(
                        substr($content, $start, $matches[2] === '' ? null : (int) $matches[2] - $start + 1),
                        ['http_code' => 206],
                    );
                },
            ),
        );
    }

    public static function shortRead(int $size, int $maxReads = 3): S3Client
    {
        $reads = 0;

        return new S3Client(
            ['region' => 'eu-west-1', 'accessKeyId' => 'k', 'accessKeySecret' => 's', 'endpoint' => 'http://s3.test'],
            null,
            new MockHttpClient(static function (string $method) use ($size, $maxReads, &$reads): MockResponse {
                if ($method === 'HEAD') {
                    return new MockResponse('', [
                        'http_code' => 200,
                        'response_headers' => ['content-length' => (string) $size],
                    ]);
                }

                if (++$reads > $maxReads) {
                    throw new RuntimeException(
                        "short-read double: more than {$maxReads} reads, the loop does not stop",
                    );
                }

                return new MockResponse('', ['http_code' => 206]);
            }),
        );
    }

    /**
     * @param list<string> $calls receives "METHOD query" of every request
     */
    public static function completingWith(int $status, array &$calls): S3Client
    {
        return new S3Client(
            ['region' => 'eu-west-1', 'accessKeyId' => 'k', 'accessKeySecret' => 's', 'endpoint' => 'http://s3.test'],
            null,
            new MockHttpClient(static function (string $method, string $url) use ($status, &$calls): MockResponse {
                $query = (string) parse_url($url, PHP_URL_QUERY);
                $calls[] = $method . ' ' . $query;

                if ($method === 'POST' && str_contains($query, 'uploads')) {
                    return new MockResponse(
                        '<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>',
                    );
                }

                if ($method === 'PUT') {
                    return new MockResponse('', ['response_headers' => ['etag' => '"etag-1"']]);
                }

                if ($method === 'POST') {
                    return new MockResponse('<Error><Code>Status' . $status . '</Code></Error>', [
                        'http_code' => $status,
                    ]);
                }

                return new MockResponse('', ['http_code' => 204]);
            }),
        );
    }
}
