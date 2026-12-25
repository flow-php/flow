<?php

declare(strict_types=1);

[, $mode, $upstream, $marker] = [...$argv, '', '', ''];

$server = stream_socket_server('tcp://127.0.0.1:0') ?: throw new RuntimeException('No free port.');

echo substr((string) strrchr((string) stream_socket_get_name($server, false), ':'), 1), "\n";

$silent = [];
$pairs = [];

while (true) {
    $read = [$server];

    foreach ($pairs as $pair) {
        if ($pair['state'] !== 'stalled') {
            $read[] = $pair['client'];
        }

        $read[] = $pair['upstream'];
    }

    $write = null;
    $except = null;

    if (stream_select($read, $write, $except, null) === false) {
        break;
    }

    foreach ($read as $stream) {
        if ($stream === $server) {
            $client = stream_socket_accept($server) ?: throw new RuntimeException('No connection.');

            if ($mode === 'silent') {
                $silent[] = $client;

                continue;
            }

            $pairs[] = [
                'client' => $client,
                'upstream' => stream_socket_client("tcp://{$upstream}") ?: throw new RuntimeException('No upstream.'),
                'state' => 'open',
            ];

            continue;
        }

        foreach ($pairs as $id => $pair) {
            if ($stream !== $pair['client'] && $stream !== $pair['upstream']) {
                continue;
            }

            $bytes = (string) fread($stream, 65_536);
            $fromClient = $stream === $pair['client'];

            if ($bytes === '' || $fromClient && $mode === 'close' && str_contains($bytes, $marker)) {
                fclose($pair['client']);
                fclose($pair['upstream']);
                unset($pairs[$id]);

                continue;
            }

            fwrite($fromClient ? $pair['upstream'] : $pair['client'], $bytes);

            if ($mode !== 'stall') {
                continue;
            }

            if ($fromClient && str_contains($bytes, $marker)) {
                $pairs[$id]['state'] = 'marked';
            } elseif (!$fromClient && $pair['state'] === 'marked') {
                $pairs[$id]['state'] = 'stalled';
            }
        }
    }
}
