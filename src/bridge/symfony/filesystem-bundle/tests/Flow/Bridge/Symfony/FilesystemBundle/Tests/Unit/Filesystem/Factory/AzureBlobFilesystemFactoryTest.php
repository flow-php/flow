<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\FilesystemBundle\Tests\Unit\Filesystem\Factory;

use Flow\Azure\SDK\BlobServiceInterface;
use Flow\Bridge\Symfony\FilesystemBundle\Exception\InvalidArgumentException;
use Flow\Bridge\Symfony\FilesystemBundle\Filesystem\Factory\AzureBlobFilesystemFactory;
use Flow\Filesystem\Bridge\Azure\AzureBlobFilesystem;
use Generator;
use Nyholm\Psr7\Factory\Psr17Factory;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use stdClass;
use Symfony\Component\HttpClient\Psr18Client;

use function base64_encode;

final class AzureBlobFilesystemFactoryTest extends TestCase
{
    public function test_applies_block_size_option(): void
    {
        $filesystem = new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => base64_encode('k')]],
            'options' => ['block_size' => 8 * 1024 * 1024, 'list_blob_max_results' => 100],
        ]);

        static::assertInstanceOf(AzureBlobFilesystem::class, $filesystem);
    }

    public function test_applies_copy_part_size_option(): void
    {
        $filesystem = new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => base64_encode('k')]],
            'options' => ['copy_part_size' => 5 * 1024 * 1024],
        ]);

        static::assertInstanceOf(AzureBlobFilesystem::class, $filesystem);
        static::assertSame(5 * 1024 * 1024, $filesystem->normalize()['options']['copy_part_size'] ?? null);
    }

    public function test_applies_bulk_delete_option(): void
    {
        $filesystem = new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => base64_encode('k')]],
            'options' => ['bulk_delete' => false],
        ]);

        static::assertFalse($filesystem->normalize()['options']['bulk_delete'] ?? null);
    }

    public function test_throws_on_invalid_bulk_delete_type(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('`options.bulk_delete` must be a boolean.');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => 'k']],
            'options' => ['bulk_delete' => 'false'],
        ]);
    }

    public function test_throws_on_invalid_copy_part_size_type(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('`options.copy_part_size` must be an integer.');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => 'k']],
            'options' => ['copy_part_size' => 'nope'],
        ]);
    }

    public function test_mode_a_builds_filesystem_from_resolved_client(): void
    {
        $filesystem = new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'my-container',
            'client' => self::createStub(BlobServiceInterface::class),
        ]);

        static::assertInstanceOf(AzureBlobFilesystem::class, $filesystem);
        static::assertSame('azure-blob', $filesystem->mount()->protocol);
    }

    public function test_mode_b_accepts_resolved_http_and_factories(): void
    {
        $filesystem = new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => [
                'account_name' => 'a',
                'auth' => ['shared_key' => base64_encode('k')],
                'http_client' => new Psr18Client(),
                'request_factory' => new Psr17Factory(),
                'stream_factory' => new Psr17Factory(),
                'logger' => new NullLogger(),
            ],
        ]);

        static::assertInstanceOf(AzureBlobFilesystem::class, $filesystem);
    }

    public function test_mode_b_builds_blob_service_from_inline_shared_key(): void
    {
        $filesystem = new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'my-container',
            'client' => [
                'account_name' => 'myaccount',
                'auth' => ['shared_key' => base64_encode('secret-key')],
            ],
        ]);

        static::assertInstanceOf(AzureBlobFilesystem::class, $filesystem);
    }

    public function test_mode_b_uses_azurite_url_factory_when_host_set(): void
    {
        $filesystem = new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'my-container',
            'client' => [
                'account_name' => 'devstoreaccount1',
                'auth' => ['shared_key' => base64_encode('devkey')],
                'url_factory' => ['host' => '127.0.0.1', 'port' => '10000', 'https' => false],
            ],
        ]);

        static::assertInstanceOf(AzureBlobFilesystem::class, $filesystem);
    }

    public function test_throws_on_invalid_block_size_type(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('block_size');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => 'k']],
            'options' => ['block_size' => 'nope'],
        ]);
    }

    public function test_throws_on_invalid_list_blob_max_results_type(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('list_blob_max_results');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => 'k']],
            'options' => ['list_blob_max_results' => 'nope'],
        ]);
    }

    public function test_throws_on_missing_container(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('non-empty `container`');

        new AzureBlobFilesystemFactory()->create('azure-blob', ['client' => []]);
    }

    public function test_throws_on_unknown_auth_keys(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('`client.auth` contains unknown keys: [sas_token]');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => base64_encode('k'), 'sas_token' => 'x']],
        ]);
    }

    public function test_throws_on_unknown_client_keys(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('`client` contains unknown keys: [nope]');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => base64_encode('k')], 'nope' => 1],
        ]);
    }

    public function test_throws_on_unknown_options_keys(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('`options` contains unknown keys: [nope]');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => base64_encode('k')]],
            'options' => ['nope' => 1],
        ]);
    }

    public function test_throws_on_unknown_top_level_keys(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('received unknown keys: [bucket]');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => base64_encode('k')]],
            'bucket' => 'no',
        ]);
    }

    public function test_throws_when_client_is_invalid_type(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            '`client` must be an array or Flow\\Azure\\SDK\\BlobServiceInterface instance',
        );

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => new stdClass(),
        ]);
    }

    public function test_throws_when_http_client_is_wrong_type(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('`client.http_client_service` must reference a service implementing');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => [
                'account_name' => 'a',
                'auth' => ['shared_key' => base64_encode('k')],
                'http_client' => new stdClass(),
            ],
        ]);
    }

    public function test_throws_when_mode_b_missing_account_name(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('`client.account_name`');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['auth' => ['shared_key' => 'k']],
        ]);
    }

    public function test_throws_when_mode_b_missing_shared_key(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('`client.auth.shared_key`');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a'],
        ]);
    }

    public function test_throws_when_no_client_supplied(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('exactly one of');

        new AzureBlobFilesystemFactory()->create('azure-blob', ['container' => 'c']);
    }

    public function test_throws_when_options_is_not_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('`options` must be an array');

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => 'k']],
            'options' => 'nope',
        ]);
    }

    public function test_type_returns_azure_blob(): void
    {
        static::assertSame('azure_blob', new AzureBlobFilesystemFactory()->type());
    }

    public function test_an_inline_client_configuration_builds_a_describable_filesystem(): void
    {
        $filesystem = new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => [
                'account_name' => 'a',
                'auth' => ['shared_key' => base64_encode('k')],
                'url_factory' => ['host' => '127.0.0.1', 'port' => '10000', 'https' => false],
            ],
        ]);
        $configuration = $filesystem->normalize();

        static::assertNotNull($configuration);
        static::assertSame(
            [
                'account_name' => 'a',
                'container' => 'c',
                'shared_key' => base64_encode('k'),
                'url' => ['azurite' => ['host' => '127.0.0.1', 'port' => '10000', 'https' => false]],
                'http' => ['timeout' => 30, 'max_duration' => 300, 'max_retries' => 3],
            ],
            $configuration['blob_service'],
        );
        static::assertSame($configuration, AzureBlobFilesystem::fromArray($configuration)->normalize());
    }

    public function test_an_injected_service_builds_a_filesystem_without_configuration(): void
    {
        static::assertNull(
            new AzureBlobFilesystemFactory()
                ->create('azure-blob', [
                    'container' => 'c',
                    'client' => self::createStub(BlobServiceInterface::class),
                ])
                ->normalize(),
        );
    }

    public function test_an_injected_logger_builds_a_filesystem_without_configuration(): void
    {
        static::assertNull(
            new AzureBlobFilesystemFactory()
                ->create('azure-blob', [
                    'container' => 'c',
                    'client' => [
                        'account_name' => 'a',
                        'auth' => ['shared_key' => base64_encode('k')],
                        'logger' => new NullLogger(),
                    ],
                ])
                ->normalize(),
        );
    }

    public static function injected_services(): Generator
    {
        yield 'http client' => ['http_client', new Psr18Client()];
        yield 'request factory' => ['request_factory', new Psr17Factory()];
        yield 'stream factory' => ['stream_factory', new Psr17Factory()];
        yield 'logger' => ['logger', new NullLogger()];
    }

    public function test_client_http_keeps_the_filesystem_describable(): void
    {
        $configuration = new AzureBlobFilesystemFactory()
            ->create('azure-blob', [
                'container' => 'c',
                'client' => [
                    'account_name' => 'a',
                    'auth' => ['shared_key' => base64_encode('k')],
                    'http' => ['timeout' => 1, 'max_duration' => 2, 'max_retries' => 0],
                ],
            ])
            ->normalize();

        static::assertNotNull($configuration);
        static::assertSame(
            ['timeout' => 1, 'max_duration' => 2, 'max_retries' => 0],
            $configuration['blob_service']['http'] ?? null,
        );
    }

    public function test_client_http_must_be_an_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Filesystem factory for backend "azure_blob" `client.http` must be an array.',
        );

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => ['account_name' => 'a', 'auth' => ['shared_key' => base64_encode('k')], 'http' => 30],
        ]);
    }

    #[DataProvider('injected_services')]
    public function test_client_http_with_an_injected_service_is_rejected(string $service, object $instance): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Filesystem factory for backend "azure_blob": client.http cannot be used together with client.http_client_service, client.request_factory_service, client.stream_factory_service or client.logger_service_id, because the limits apply only to the client the bundle builds.',
        );

        new AzureBlobFilesystemFactory()->create('azure-blob', [
            'container' => 'c',
            'client' => [
                'account_name' => 'a',
                'auth' => ['shared_key' => base64_encode('k')],
                'http' => ['timeout' => 1],
                $service => $instance,
            ],
        ]);
    }
}
