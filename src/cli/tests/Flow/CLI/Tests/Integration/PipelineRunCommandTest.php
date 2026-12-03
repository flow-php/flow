<?php

declare(strict_types=1);

namespace Flow\CLI\Tests\Integration;

use Flow\CLI\Command\PipelineRunCommand;
use Flow\ETL\Tests\Context\CommandOutputNormalizer;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Exception\InvalidArgumentException;
use Symfony\Component\Console\Exception\InvalidOptionException;
use Symfony\Component\Console\Tester\CommandTester;

final class PipelineRunCommandTest extends TestCase
{
    public function test_config_option_is_not_accepted(): void
    {
        $this->expectException(InvalidOptionException::class);
        $this->expectExceptionMessageIsOrContains('The "--config" option does not exist.');

        new CommandTester(new PipelineRunCommand('run'))->execute([
            'pipeline-file' => __DIR__ . '/Fixtures/pipeline.php',
            '--config' => 'x.php',
        ]);
    }

    public function test_run_and_analyze_command(): void
    {
        $tester = new CommandTester(new PipelineRunCommand('run'));

        $tester->execute([
            'pipeline-file' => __DIR__ . '/Fixtures/pipeline.php',
            '--analyze' => true,
            '--stats-schema' => true,
            '--stats-columns' => true,
        ]);

        $tester->assertCommandIsSuccessful();

        CommandOutputNormalizer::assertCommandOutputContains(<<<'OUTPUT'
            +----+---------+--------+
            | id |    name | active |
            +----+---------+--------+
            |  1 | User 01 |   true |
            |  2 | User 02 |  false |
            |  3 | User 03 |   true |
            +----+---------+--------+
            3 rows


            Schema
            ------

            ┌────────┬─────────┬──────────┬──────────┐
            │ Name   │ Type    │ Nullable │ Metadata │
            ├────────┼─────────┼──────────┼──────────┤
            │ id     │ integer │ true     │ {}       │
            │ name   │ string  │ true     │ {}       │
            │ active │ boolean │ true     │ {}       │
            └────────┴─────────┴──────────┴──────────┘

            Columns
            -------

            ┌────────┬─────────┬───────┬─────────────────┬───────┬──────┬────────────┬────────────┬────────────────────┬────────────────────┐
            │ Name   │ Type    │ Nulls │ Distinct Values │ Min   │ Max  │ Min Length │ Max Length │ Min Elements Count │ Max Elements Count │
            ├────────┼─────────┼───────┼─────────────────┼───────┼──────┼────────────┼────────────┼────────────────────┼────────────────────┤
            │ id     │ integer │ 0     │ 3               │ 1     │ 3    │ -          │ -          │ -                  │ -                  │
            │ name   │ string  │ 0     │ 3               │ -     │ -    │ 7          │ 7          │ -                  │ -                  │
            │ active │ boolean │ 0     │ 2               │ false │ true │ -          │ -          │ -                  │ -                  │
            └────────┴─────────┴───────┴─────────────────┴───────┴──────┴────────────┴────────────┴────────────────────┴────────────────────┘

            OUTPUT, $tester->getDisplay());
    }

    public function test_run_and_analyze_command_lists_declared_and_measured_source_rows(): void
    {
        $tester = new CommandTester(new PipelineRunCommand('run'));

        $tester->execute([
            'pipeline-file' => __DIR__ . '/Fixtures/pipeline.php',
            '--analyze' => true,
            '--stats-sources' => true,
        ]);

        $tester->assertCommandIsSuccessful();

        CommandOutputNormalizer::assertCommandOutputContains(<<<'OUTPUT'
            Sources
            -------

            ┌────────────────┬───────────────┬───────────────┬────────────┐
            │ Extractor      │ Declared Rows │ Measured Rows │ Rows Error │
            ├────────────────┼───────────────┼───────────────┼────────────┤
            │ ArrayExtractor │ exact 3       │ 3             │ 0%         │
            └────────────────┴───────────────┴───────────────┴────────────┘
            OUTPUT, $tester->getDisplay());
    }

    public function test_run_command(): void
    {
        $tester = new CommandTester(new PipelineRunCommand('run'));

        $tester->execute(['pipeline-file' => __DIR__ . '/Fixtures/pipeline.php']);

        $tester->assertCommandIsSuccessful();

        CommandOutputNormalizer::assertCommandOutputContains(<<<'OUTPUT'
            +----+---------+--------+
            | id |    name | active |
            +----+---------+--------+
            |  1 | User 01 |   true |
            |  2 | User 02 |  false |
            |  3 | User 03 |   true |
            +----+---------+--------+
            3 rows
            OUTPUT, $tester->getDisplay());
    }

    public function test_run_command_without_pipeline_input_file_provided(): void
    {
        $tester = new CommandTester(new PipelineRunCommand('run'));

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Argument \'pipeline-file\' is required.');

        $tester->execute([]);
    }

    public function test_pipeline_run_command_registers_as_pipeline_run_with_the_run_alias(): void
    {
        $application = new Application();
        $application->addCommands([new PipelineRunCommand()]);

        static::assertInstanceOf(PipelineRunCommand::class, $application->find('pipeline:run'));
        static::assertInstanceOf(PipelineRunCommand::class, $application->find('run'));
    }
}
