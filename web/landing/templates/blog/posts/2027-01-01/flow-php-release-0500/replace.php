<?php

declare(strict_types=1);

use Flow\Filesystem\Exception\FileChangedException;

use function Flow\Filesystem\DSL\{native_local_filesystem, path};

$filesystem = native_local_filesystem();
$path = path(__DIR__ . '/index.txt');

while (true) {
    $source = $filesystem->readFrom($path);
    $index = $source->content() . "42\n";
    $stream = $filesystem->replace($path, $source->version());

    try {
        $stream->append($index)->close();

        break;
    } catch (FileChangedException) {
        // another process was faster, read the newer file and try again
    }
}
