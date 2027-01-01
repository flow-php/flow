<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Error;
use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\Foundation\Exception\RemoteStepException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Throwable;

use function array_key_exists;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function is_array;
use function is_int;
use function is_string;
use function preg_match;
use function sprintf;
use function ucfirst;

final readonly class Result
{
    public const string UNDECLARED_EXTENSION = 'the extension providing it is not declared: pass it through Description::compose(..., extensions: [...])';

    /**
     * @param int $status 0 when handled, else the exit status or 1
     * @param array<string, mixed> $message on failure, 'corrupted_record' when the task refused one
     * @param null|int $peakBytes null when the worker crashed
     * @param null|string $exceptionClass null when the worker crashed
     */
    public function __construct(
        public int $index,
        public int $status,
        public string $output,
        public array $message,
        public int $pid,
        public ?int $peakBytes,
        public ?string $exceptionClass = null,
    ) {}

    public static function failed(int $index, Throwable $e, int $pid, int $peakBytes): self
    {
        $output = self::output($e);

        for ($cause = $e; $cause !== null; $cause = $cause->getPrevious()) {
            if (
                $cause instanceof Error
                && preg_match('/^(Class "[^"]+" not found|Call to undefined function )/', $cause->getMessage()) === 1
            ) {
                $output .= "\n" . self::UNDECLARED_EXTENSION;

                break;
            }
        }

        return new self(
            $index,
            1,
            $output,
            $e instanceof CorruptedRecordException ? ['corrupted_record' => $e->toRecord()] : [],
            $pid,
            $peakBytes,
            $e::class,
        );
    }

    /**
     * @throws RuntimeException
     */
    public static function fromEnvelope(int $index, string $envelope): self
    {
        try {
            $decoded = Json::decode($envelope);
        } catch (Throwable $e) {
            throw new RuntimeException(sprintf('Result %d envelope is not JSON: %s', $index, $e->getMessage()), 0, $e);
        }

        if (!array_key_exists('status', $decoded) || !is_int($decoded['status'])) {
            throw new RuntimeException(sprintf('Result %d envelope has no integer "status"', $index));
        }

        if (!array_key_exists('pid', $decoded) || !is_int($decoded['pid'])) {
            throw new RuntimeException(sprintf('Result %d envelope has no integer "pid"', $index));
        }

        $pid = $decoded['pid'];
        $peakBytes = match (true) {
            ($decoded['peak_bytes'] ?? null) === null => null,
            is_int($decoded['peak_bytes']) => $decoded['peak_bytes'],
            default => throw new RuntimeException(sprintf('Result %d envelope has a non-integer "peak_bytes"', $index)),
        };

        if ($decoded['status'] === 0) {
            if (!array_key_exists('message', $decoded) || !is_array($decoded['message'])) {
                throw new RuntimeException(sprintf('Result %d envelope has no "message" object', $index));
            }

            /** @var array<string, mixed> $message */
            $message = $decoded['message'];

            return new self($index, 0, '', $message, $pid, $peakBytes);
        }

        if (!array_key_exists('output', $decoded) || !is_string($decoded['output'])) {
            throw new RuntimeException(sprintf('Result %d envelope has no "output" string', $index));
        }

        if (!is_string($decoded['exception_class'] ?? '')) {
            throw new RuntimeException(sprintf('Result %d envelope has a non-string "exception_class"', $index));
        }

        /** @var array<string, mixed> $message */
        $message = is_array($decoded['message'] ?? null) ? $decoded['message'] : [];

        return new self(
            $index,
            $decoded['status'],
            $decoded['output'],
            $message,
            $pid,
            $peakBytes,
            is_string($decoded['exception_class'] ?? null) ? $decoded['exception_class'] : null,
        );
    }

    public static function output(Throwable $e): string
    {
        return sprintf("%s: %s\n%s", $e::class, $e->getMessage(), $e->getTraceAsString());
    }

    public function counts(): TaskCounts
    {
        return TaskCounts::fromArray(type_array()->assert($this->message['counts'] ?? null));
    }

    /**
     * @return array<array-key, mixed>
     */
    public function written(): array
    {
        return type_array()->assert($this->message['written'] ?? null);
    }

    public function readFailure(string $stage): ?RemoteStepException
    {
        $failure = type_optional(type_array())->assert($this->message['read_failure'] ?? null);

        return $failure === null
            ? null
            : RemoteStepException::of(
                type_string()->assert($failure['class'] ?? null),
                type_string()->assert($failure['output'] ?? null),
                ucfirst($stage) . ' ' . $this->index,
            );
    }

    public function failure(string $stage): CorruptedRecordException|RemoteStepException
    {
        $remote = RemoteStepException::of(
            $this->exceptionClass,
            // a worker that died without an exception wrote no output of its own: its exit status says what happened
            $this->exceptionClass === null
                ? sprintf("Task %d failed with status %d:\n%s", $this->index, $this->status, $this->output)
                : $this->output,
            ucfirst($stage) . ' ' . $this->index,
        );
        $record = type_optional(type_array())->assert($this->message['corrupted_record'] ?? null);

        // a refused corrupted record is caught as one, as serial throws it; the worker's trace is its cause
        return $record === null ? $remote : CorruptedRecordException::fromRecord($record, $remote);
    }

    public function envelope(): string
    {
        return Json::encode(
            $this->status === 0
                ? ['status' => 0, 'pid' => $this->pid, 'peak_bytes' => $this->peakBytes, 'message' => $this->message]
                : [
                    'status' => $this->status,
                    'pid' => $this->pid,
                    'peak_bytes' => $this->peakBytes,
                    'output' => $this->output,
                    'exception_class' => $this->exceptionClass,
                    'message' => $this->message,
                ],
        );
    }
}
