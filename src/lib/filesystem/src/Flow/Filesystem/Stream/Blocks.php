<?php

declare(strict_types=1);

namespace Flow\Filesystem\Stream;

use Flow\Filesystem\Exception\InvalidArgumentException;
use Flow\Filesystem\Stream\Block\BlockVoidLifecycle;
use Flow\Filesystem\Stream\Block\NativeLocalFileBlocksFactory;

use function array_merge;
use function count;
use function ftell;
use function gettype;
use function is_resource;
use function str_split;
use function strlen;
use function substr;

/**
 * BlockLifecycle::filled() fires per full block so remote filesystems upload it.
 */
final class Blocks
{
    /**
     * @var array<Block>
     */
    private array $blocks = [];

    private Block $currentBlock;

    private int $size = 0;

    /**
     * @param int<1, max> $blockSize block size in bytes
     */
    public function __construct(
        private readonly int $blockSize,
        private readonly BlockFactory $blockFactory = new NativeLocalFileBlocksFactory(),
        private readonly BlockLifecycle $blockLifecycle = new BlockVoidLifecycle(),
    ) {
        /**
         * @mago-ignore analysis:redundant-condition-given-docblock-type
         * @mago-ignore analysis:docblock-type-contradiction
         */
        if ($this->blockSize < 1) {
            throw new InvalidArgumentException('Block size must be greater than 0');
        }

        $this->currentBlock = $this->blockFactory->create($this->blockSize);
    }

    /**
     * @return array<Block>
     */
    public function all(): array
    {
        return array_merge($this->blocks, [$this->currentBlock]);
    }

    public function append(string $data): void
    {
        foreach (str_split($data, $this->blockSize) as $chunk) {
            if ($this->block()->spaceLeft() < strlen($chunk)) {
                // cut the chunk to fit into the block, store it in the block and move remaining part to next block
                $spaceLeft = $this->block()->spaceLeft();
                $this->block()->append(substr($chunk, 0, $spaceLeft));
                $this->block()->append(substr($chunk, $spaceLeft));
            } else {
                $this->block()->append($chunk);
            }
        }

        $this->size += strlen($data);
    }

    /**
     * @return Block - current block that might not be filled yet
     */
    public function block(): Block
    {
        if ($this->currentBlock->spaceLeft() === 0) {
            $this->blocks[] = $this->currentBlock;
            $this->blockLifecycle->filled($this->currentBlock);
            $this->currentBlock = $this->blockFactory->create($this->blockSize);
        }

        return $this->currentBlock;
    }

    public function count(): int
    {
        return count($this->blocks) + 1;
    }

    public function done(): void
    {
        if ($this->currentBlock->size() === 0) {
            return;
        }

        $this->blocks[] = $this->currentBlock;
        $this->blockLifecycle->filled($this->currentBlock);
    }

    /**
     * @param resource $resource
     */
    public function fromResource($resource): void
    {
        if (!is_resource($resource)) {
            throw new InvalidArgumentException(
                'DestinationStream::fromResource expects resource type, given: ' . gettype($resource),
            );
        }

        $offset = ftell($resource);

        if ($offset === false) {
            throw new InvalidArgumentException('Cannot determine current position in the stream');
        }

        // feof() stays false after a plain file copy on PHP 8.6
        do {
            $bytesCopied = $this->block()->fromResource($resource, $offset);
            $offset += $bytesCopied;
            $this->size += $bytesCopied;
        } while ($bytesCopied > 0);
    }

    public function size(): int
    {
        return $this->size;
    }
}
