<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Exchange;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Runtime\Task\Task;
use Flow\Filesystem\Exception\FileExistsException;
use Flow\Filesystem\Exception\RuntimeException as FilesystemRuntimeException;
use Flow\Filesystem\Filesystem;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Local\Permissions;
use Flow\Filesystem\Path;
use Flow\Filesystem\Path\Filter\KeepAll;
use SensitiveParameter;

use function bin2hex;
use function implode;
use function in_array;
use function preg_match;
use function preg_replace;
use function random_bytes;
use function sprintf;
use function str_starts_with;

final class DiskExchange implements Exchange
{
    private const string PREFIX = 'flow-run-';

    // the optional hex prefix is a temp file of create() or report(), left behind by a worker killed while writing it
    private const string OWN_ENTRY = '/^(\.[0-9a-f]{16}\.)?(context|closed)$|^(tasks|running|results|progress)\/(\.[0-9a-f]{16}\.)?\d+$/';

    private const array SUBDIRECTORIES = ['tasks', 'running', 'results', 'progress'];

    private int $next = 0;

    private int $published = 0;

    private function __construct(
        private readonly Filesystem $filesystem,
        private readonly Path $directory,
        private readonly Cipher $cipher,
    ) {}

    /**
     * @throws InvalidArgumentException when $root is not a directory, or a sensitive context $cipher does not protect
     * @throws RuntimeException when the context cannot be written
     */
    public static function create(Path $root, Cipher $cipher, #[SensitiveParameter] Description $context): self
    {
        $filesystem = new NativeLocalFilesystem(permissions: Permissions::private());

        if ($filesystem->status($root)?->isDirectory() !== true) {
            throw new InvalidArgumentException('Exchange root must be an existing directory, given: ' . $root->uri());
        }

        if ($context->sensitive() && !$cipher->protects()) {
            throw new InvalidArgumentException('The launch context holds a secret, the exchange does not cipher it');
        }

        $exchange = new self($filesystem, $root->suffix('/' . self::PREFIX . bin2hex(random_bytes(8))), $cipher);
        $exchange->write('context', Json::encode($context->normalize()));

        return $exchange;
    }

    /**
     * @param string $address file:///…/flow-run-<16 hex>
     *
     * @throws InvalidArgumentException on an address this exchange does not serve
     * @throws RuntimeException when the exchange is gone
     */
    public static function open(string $address, Cipher $cipher): self
    {
        $masked = preg_replace('#//[^/@]*@#', '//***@', $address) ?? $address;

        if (!str_starts_with($address, 'file://')) {
            throw new InvalidArgumentException('Exchange address must start with file://, given: ' . $masked);
        }

        $directory = Path::from($address);

        if (preg_match('/^' . self::PREFIX . '[0-9a-f]{16}$/', $directory->basename()) !== 1) {
            throw new InvalidArgumentException('Exchange address must name a flow-run-<16 hex> directory, given: '
            . $masked);
        }

        $exchange = new self(new NativeLocalFilesystem(permissions: Permissions::private()), $directory, $cipher);

        if ($exchange->filesystem->status($exchange->file('context')) === null) {
            throw new RuntimeException('Exchange is gone: ' . $masked);
        }

        return $exchange;
    }

    public function address(): string
    {
        return $this->directory->uri();
    }

    public function claim(int $workerPid): ?Claim
    {
        // tasks arrive in index order from 0, so the first one not published yet ends the queue for now
        while ($this->filesystem->status($this->file('tasks/' . $this->next)) !== null) {
            $index = $this->next++;

            // a stat is far cheaper than an exclusive create that fails
            if ($this->filesystem->status($this->file('running/' . $index)) !== null) {
                continue;
            }

            try {
                $this->filesystem
                    ->create($this->file('running/' . $index))
                    ->append((string) $workerPid)
                    ->close();
            } catch (FileExistsException) {
                // another worker claimed it first; the next one may still be free
                continue;
            }

            return new Claim($index, $this->read('tasks/' . $index));
        }

        return null;
    }

    public function claimedBy(int $index): ?int
    {
        $running = $this->file('running/' . $index);

        if ($this->filesystem->status($running) === null) {
            return null;
        }

        $workerPid = $this->filesystem->readFrom($running)->content();

        return preg_match('/^\d+$/', $workerPid) === 1 ? (int) $workerPid : null;
    }

    public function close(): void
    {
        try {
            $this->filesystem->create($this->file('closed'))->close();
        } catch (FileExistsException) {
            // closed already
        }
    }

    public function closed(): bool
    {
        return $this->filesystem->status($this->file('closed')) !== null;
    }

    public function complete(int $index, string $envelope): void
    {
        $this->write('results/' . $index, $envelope);
    }

    public function context(): Description
    {
        return Description::fromArray(Json::decode($this->read('context')));
    }

    /**
     * @throws RuntimeException when a foreign entry is found
     */
    public function destroy(): void
    {
        for ($index = 0; $this->filesystem->rm($this->file('tasks/' . $index)); $index++) {
            $this->filesystem->rm($this->file('running/' . $index));
            $this->filesystem->rm($this->file('results/' . $index));
        }

        $this->filesystem->rm($this->file('context'));
        $this->filesystem->rm($this->file('closed'));
        $foreign = [];

        foreach (self::SUBDIRECTORIES as $subdirectory) {
            $foreign = [...$foreign, ...$this->removeDirectory($this->file($subdirectory), $subdirectory . '/')];
        }

        if ($foreign === []) {
            $foreign = $this->removeDirectory($this->directory, '');
        }

        if ($foreign !== []) {
            throw new RuntimeException(
                'Exchange ' . $this->directory->path() . ' holds entries it did not create, left in place: '
                    . implode(', ', $foreign),
            );
        }
    }

    public function publish(Task $task): void
    {
        if ($task->sensitive && !$this->cipher->protects()) {
            throw new InvalidArgumentException(
                'Task ' . $task->index . ' holds a secret, the exchange does not cipher it',
            );
        }

        if ($task->index < $this->published) {
            throw new InvalidArgumentException('Task ' . $task->index . ' was already published');
        }

        if ($task->index > $this->published) {
            throw new InvalidArgumentException(sprintf(
                'Task %d cannot be published before task %d: an exchange takes tasks in index order from 0, '
                . 'so publish task %d next',
                $task->index,
                $this->published,
                $this->published,
            ));
        }

        try {
            $this->write('tasks/' . $task->index, $task->envelope);
        } catch (FileExistsException) {
            throw new InvalidArgumentException('Task ' . $task->index . ' was already published');
        }

        $this->published++;
    }

    public function report(int $workerPid, string $envelope): void
    {
        $name = 'progress/' . $workerPid;
        $temporary = $this->file('progress/.' . bin2hex(random_bytes(8)) . '.' . $workerPid);
        $this->filesystem->writeTo($temporary)->append($this->cipher->encrypt($envelope, $name))->close();

        if (!$this->filesystem->mv($temporary, $this->file($name))) {
            throw new RuntimeException('Worker ' . $workerPid . ' could not publish its progress report');
        }
    }

    public function reports(): array
    {
        $reports = [];

        foreach ($this->indexes('progress') as $workerPid) {
            // a report that does not decrypt is skipped: progress never fails a run
            try {
                $reports[$workerPid] = $this->read('progress/' . $workerPid);
            } catch (RuntimeException) {
                continue;
            }
        }

        return $reports;
    }

    public function result(int $index): ?string
    {
        if ($this->filesystem->status($this->file('results/' . $index)) === null) {
            return null;
        }

        return $this->read('results/' . $index);
    }

    private function file(string $name): Path
    {
        return $this->directory->suffix('/' . $name);
    }

    /**
     * @return list<string> the entries this exchange did not create, left in place
     */
    private function removeDirectory(Path $directory, string $prefix): array
    {
        try {
            $this->filesystem->rm($directory, false);

            return [];
        } catch (FilesystemRuntimeException) {
            // only a directory that is not empty is listed: a worker pid, a temp file left behind or a foreign entry
        }

        $foreign = [];

        foreach ($this->filesystem->list($directory->suffix('/*'), new KeepAll()) as $status) {
            $name = $prefix . $status->path->basename();

            if ($status->isDirectory() && in_array($name, self::SUBDIRECTORIES, true)) {
                continue;
            }

            if ($status->isFile() && preg_match(self::OWN_ENTRY, $name) === 1) {
                $this->filesystem->rm($status->path);
            } else {
                $foreign[] = $name;
            }
        }

        if ($foreign === []) {
            $this->filesystem->rm($directory, false);
        }

        return $foreign;
    }

    /**
     * @return list<int>
     */
    private function indexes(string $subdirectory): array
    {
        $indexes = [];

        foreach ($this->filesystem->list($this->file($subdirectory . '/*')) as $status) {
            if (preg_match('/^\d+$/', $status->path->basename()) === 1) {
                $indexes[] = (int) $status->path->basename();
            }
        }

        return $indexes;
    }

    private function read(string $name): string
    {
        return $this->cipher->decrypt($this->filesystem->readFrom($this->file($name))->content(), $name);
    }

    /**
     * @throws FileExistsException when the name was written already
     */
    private function write(string $name, #[SensitiveParameter] string $message): void
    {
        $this->filesystem->create($this->file($name))->append($this->cipher->encrypt($message, $name))->close();
    }
}
