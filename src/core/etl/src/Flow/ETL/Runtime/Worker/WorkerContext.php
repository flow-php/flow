<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Worker;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Reader;
use Flow\ETL\Runtime\Config;
use Flow\ETL\Runtime\ErrorHandler;
use Flow\ETL\Runtime\ErrorHandler\ThrowError;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Values\Column\AdaptiveBackend;
use Flow\ETL\Values\Column\Backend;
use SensitiveParameter;

use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_null;
use function Flow\Types\DSL\type_union;
use function max;
use function sprintf;

final readonly class WorkerContext implements Describable
{
    // every report is an encrypted file write and a parent read: faster than this costs more than any console shows
    public const float FASTEST_REPORT_SECONDS = 0.25;

    /**
     * @param null|float $heartbeatSeconds how often a worker reports; null: nobody listens, no reports
     * @param list<Reader&Describable> $readers the launch's shared readers, a read's key is its position
     */
    public function __construct(
        public Backend&Describable $backend,
        public ErrorHandler $errorHandler,
        public ?float $heartbeatSeconds = null,
        public array $readers = [],
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        $backend = $rebuild->of($data['backend'] ?? null, Backend::class);

        if (!$backend instanceof Describable) {
            throw new InvalidArgumentException('A WorkerContext is rebuilt only from Describable collaborators');
        }

        $readers = [];

        foreach ($rebuild->all($data['readers'] ?? [], Reader::class) as $reader) {
            if (!$reader instanceof Describable) {
                throw new InvalidArgumentException('A WorkerContext is rebuilt only from Describable collaborators');
            }

            $readers[] = $reader;
        }

        return new self(
            $backend,
            $rebuild->of($data['error_handler'] ?? null, ErrorHandler::class),
            type_union(type_float(), type_null())->assert($data['heartbeat_seconds'] ?? null),
            $readers,
        );
    }

    /**
     * @param Progress $progress the launch's progress: its interval is how often the workers report
     */
    public static function of(FlowContext $context, Progress $progress = new VoidProgress()): ?self
    {
        $backend = $context->backend();
        $errorHandler = $context->errorHandler();

        if (!$backend instanceof Describable) {
            return null;
        }

        if ($backend->describe() === null || $errorHandler->describe() === null) {
            return null;
        }

        return new self($backend, $errorHandler, self::reportSeconds($progress));
    }

    public static function readOnly(Progress $progress = new VoidProgress()): self
    {
        // no step reads the handler and extraction errors are the parent's, so any describable pair will do
        return new self(new AdaptiveBackend(), new ThrowError(), self::reportSeconds($progress));
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, [
            'backend' => $this->backend,
            'error_handler' => $this->errorHandler,
            'heartbeat_seconds' => $this->heartbeatSeconds,
            'readers' => $this->readers,
        ]);
    }

    /**
     * @param list<Reader&Describable> $readers
     */
    public function withReaders(array $readers): self
    {
        return new self($this->backend, $this->errorHandler, $this->heartbeatSeconds, $readers);
    }

    /**
     * @throws RuntimeException
     */
    public function reader(int $key): Reader&Describable
    {
        return (
            $this->readers[$key] ?? throw new RuntimeException(sprintf(
                'Task refers to shared reader %d, which the launch context does not carry',
                $key,
            ))
        );
    }

    private static function reportSeconds(Progress $progress): ?float
    {
        $seconds = $progress->reportsEverySeconds();

        return $seconds === null ? null : max(self::FASTEST_REPORT_SECONDS, $seconds);
    }

    public function flowContext(Config $config): FlowContext
    {
        return new FlowContext($config)->withErrorHandler($this->errorHandler);
    }
}
