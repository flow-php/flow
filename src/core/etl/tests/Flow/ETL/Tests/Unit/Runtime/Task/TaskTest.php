<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Tests\Double\EchoTask;
use Flow\ETL\Tests\Double\NotDescribable;
use Flow\ETL\Tests\Double\SecretTask;
use Flow\ETL\Tests\Double\WorkerRuntimeTask;
use JsonException;
use PHPUnit\Framework\TestCase;

final class TaskTest extends TestCase
{
    public function test_the_envelope_carries_the_format_the_index_and_the_handler(): void
    {
        $task = Task::of(new EchoTask('x'), 4);

        static::assertSame(
            [
                'format' => Task::FORMAT,
                'index' => 4,
                'handler' => ['class' => EchoTask::class, 'secret' => false, 'data' => ['value' => 'x']],
            ],
            Json::decode($task->envelope),
        );
        static::assertSame(4, $task->index);
        static::assertFalse($task->sensitive);
    }

    public function test_the_task_carries_the_handlers_extensions_and_settings(): void
    {
        $task = Task::of(new WorkerRuntimeTask(['zlib'], ['precision' => '17']), 0);

        static::assertSame(['zlib'], $task->extensions);
        static::assertSame(['precision' => ['value' => '17', 'class' => WorkerRuntimeTask::class]], $task->settings);
        static::assertSame([], Task::of(new EchoTask('x'), 0)->extensions);
        static::assertSame([], Task::of(new EchoTask('x'), 0)->settings);
    }

    public function test_sensitivity_follows_the_description(): void
    {
        static::assertTrue(Task::of(new SecretTask('t'), 0)->sensitive);
    }

    public function test_a_handler_without_a_description_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('cannot be described, so it cannot run in a worker');

        Task::of(new NotDescribable(), 0);
    }

    public function test_a_negative_index_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);

        Task::of(new EchoTask('x'), -1);
    }

    public function test_data_that_is_not_utf8_throws(): void
    {
        $this->expectException(JsonException::class);

        Task::of(new EchoTask("\xff"), 0);
    }
}
