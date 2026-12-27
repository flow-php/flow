<?php

declare(strict_types=1);

$server = stream_socket_server('tcp://127.0.0.1:0') ?: throw new RuntimeException('No free port.');
$responses = [];

foreach (explode(',', (string) fgets(STDIN)) as $length) {
    $responses[] = (int) $length > 0 ? (string) stream_get_contents(STDIN, (int) $length) : '';
}

echo substr((string) strrchr((string) stream_socket_get_name($server, false), ':'), 1), "\n";

foreach ($responses as $position => $response) {
    $connection = stream_socket_accept($server, 5) ?: throw new RuntimeException('No request within 5 seconds.');
    $request = '';

    while (!str_contains($request, "\r\n\r\n") && !feof($connection)) {
        $request .= (string) fread($connection, 8192);
    }

    [$head, $body] = [...explode("\r\n\r\n", $request, 2), ''];
    $matches = [];
    preg_match('/Content-Length: (\d+)/i', $head, $matches);

    while (strlen($body) < (int) ($matches[1] ?? 0) && !feof($connection)) {
        $body .= (string) fread($connection, 8192);
    }

    if (preg_match('/Transfer-Encoding: chunked/i', $head) === 1) {
        while (!str_ends_with($body, "0\r\n\r\n") && !feof($connection)) {
            $body .= (string) fread($connection, 8192);
        }

        $chunks = $body;
        $body = '';

        while (($length = (int) hexdec((string) strstr($chunks, "\r\n", true))) > 0) {
            $start = (int) strpos($chunks, "\r\n") + 2;
            $body .= substr($chunks, $start, $length);
            $chunks = substr($chunks, $start + $length + 2);
        }
    }

    echo json_encode("{$head}\r\n\r\n{$body}"), "\n";
    fwrite($connection, $response);

    if ($position === (count($responses) - 1)) {
        fwrite($connection, (string) stream_get_contents(STDIN));
    }

    fclose($connection);
}
