<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use ArrayObject;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\DependencyInjection\ContainerBuilder;

final class MigrationContextTest extends CommandTestCase
{
    public function test_migration_reads_a_service_and_a_context_value(): void
    {
        $this->server->execute("CREATE DATABASE {$this->database}");
        $this->context->shutdown();
        $this->context->bootForCommands(
            $this->database,
            $this->migrations->path()->path(),
            ['context' => ['tenant' => 'acme']],
            static function (ContainerBuilder $container): void {
                $container
                    ->register('test.names', ArrayObject::class)
                    ->setArguments([['table' => 'events']])
                    ->setPublic(true);
            },
        );
        $this->migrations->writeFile('20270101000001_events/migration.php', <<<'PHP'
            <?php

            declare(strict_types=1);

            use Flow\ClickHouse\Migrations\Migration;
            use Flow\ClickHouse\Migrations\MigrationContext;

            return new class implements Migration {
                public function migrate(MigrationContext $context): void
                {
                    $context->client->execute(sprintf(
                        'CREATE TABLE %s_%s (id UInt64) ENGINE = MergeTree ORDER BY id',
                        $context->attribute('service_container')->get('test.names')['table'],
                        $context->attribute('tenant'),
                    ));
                }
            };

            PHP);

        static::assertSame(Command::SUCCESS, $this->command('migrate')->getStatusCode());
        static::assertContains('events_acme', $this->tables());
    }
}
