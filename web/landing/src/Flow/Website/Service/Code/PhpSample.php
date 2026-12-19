<?php

declare(strict_types=1);

namespace Flow\Website\Service\Code;

use PhpToken;

use function count;
use function ltrim;
use function str_starts_with;
use function strlen;
use function strpos;
use function strrpos;
use function substr;

final readonly class PhpSample
{
    public function __construct(
        public string $source,
        public string $prelude,
        public string $imports,
        public string $body,
        public int $importCount,
    ) {}

    public static function fromSource(string $source): self
    {
        $openTag = str_starts_with(ltrim($source), '<?php') ? '' : '<?php ';
        $tokens = PhpToken::tokenize($openTag . $source);
        $total = count($tokens);
        $index = 0;
        $importsStart = null;
        $importsEnd = null;
        $importCount = 0;

        while ($index < $total) {
            $token = $tokens[$index];

            if ($token->is([T_OPEN_TAG, T_WHITESPACE, T_COMMENT, T_DOC_COMMENT])) {
                $index++;

                continue;
            }

            if (!$token->is([T_DECLARE, T_NAMESPACE, T_USE])) {
                break;
            }

            $names = 1;
            $end = $index + 1;

            while ($end < $total && $tokens[$end]->text !== ';' && ($token->is(T_USE) || $tokens[$end]->text !== '{')) {
                $names += $tokens[$end]->text === ',' ? 1 : 0;
                $end++;
            }

            if ($end >= $total || $tokens[$end]->text !== ';') {
                break;
            }

            if ($token->is(T_USE)) {
                $importCount += $names;
                $importsStart ??= $token->pos - strlen($openTag);
                $importsEnd = $tokens[$end]->pos + 1 - strlen($openTag);
            }

            $index = $end + 1;
        }

        if ($importsStart === null || $importsEnd === null) {
            return new self($source, '', '', $source, 0);
        }

        $lineStart = strrpos(substr($source, 0, $importsStart), "\n");
        $start = $lineStart === false ? 0 : $lineStart + 1;
        $lineEnd = strpos($source, "\n", $importsEnd);
        $cut = $lineEnd === false ? strlen($source) : $lineEnd + 1;

        return new self(
            $source,
            substr($source, 0, $start),
            substr($source, $start, $cut - $start),
            substr($source, $cut),
            $importCount,
        );
    }
}
