<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Worker;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Runtime\Config;
use Flow\ETL\Runtime\Exchange\Exchange;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Task\TaskHandler;
use Flow\ETL\Values\Memory\Unit;
use Throwable;

use function array_key_exists;
use function getmypid;
use function is_array;
use function sprintf;
use function usleep;

final readonly class WorkerLoop
{
    /**
     * @param int<1, max> $maxTasks
     * @param int<1, max> $memoryShare
     * @param int<1, max> $idleMicroseconds
     *
     * @throws RuntimeException on a task of another format or an index that does not match its name
     */
    public function run(
        Exchange $exchange,
        Config $config,
        WorkerContext $context,
        int $maxTasks,
        int $memoryShare,
        int $idleMicroseconds = 1_000,
    ): int {
        $handled = 0;
        $pid = getmypid() ?: 0;
        // the steps are rebuilt per task, while a stage counts every row this worker handled, as the read does
        $rebuild = new Rebuild($config->progress(), $memoryShare);

        while (true) {
            $claim = $exchange->claim($pid);

            if ($claim === null) {
                if ($exchange->closed()) {
                    return $handled;
                }

                usleep($idleMicroseconds);

                continue;
            }

            $envelope = Json::decode($claim->envelope);

            if (($envelope['format'] ?? null) !== Task::FORMAT) {
                throw new RuntimeException(sprintf('Unsupported task format: %s', Json::encode([
                    'format' => $envelope['format'] ?? null,
                ])));
            }

            if (($envelope['index'] ?? null) !== $claim->index) {
                throw new RuntimeException(sprintf('Task %d carries index %s', $claim->index, Json::encode([
                    'index' => $envelope['index'] ?? null,
                ])));
            }

            // one bad task must not kill the worker: its failure completes as a Result with status 1
            try {
                if (!array_key_exists('handler', $envelope) || !is_array($envelope['handler'])) {
                    throw new RuntimeException(sprintf('Task %d carries no handler', $claim->index));
                }

                $handler = $rebuild->object(Description::fromArray($envelope['handler']), TaskHandler::class);
                $result = new Result(
                    $claim->index,
                    0,
                    '',
                    $handler->handle($context->flowContext($config), $context),
                    $pid,
                    Unit::processPeak()->inBytes(),
                );
            } catch (Throwable $e) {
                $result = Result::failed($claim->index, $e, $pid, Unit::processPeak()->inBytes());
            }

            // reported before the result, so the parent's last read after the launch sees every row of this task
            $config->heartbeat()?->beatNow();
            $exchange->complete($claim->index, $result->envelope());
            $handled++;

            if ($handled >= $maxTasks) {
                return $handled;
            }
        }
    }
}
