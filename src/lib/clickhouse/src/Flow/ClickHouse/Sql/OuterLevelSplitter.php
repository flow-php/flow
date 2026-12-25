<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Sql;

use Generator;
use InvalidArgumentException;

use function array_slice;
use function preg_match;
use function sprintf;
use function str_contains;
use function strcspn;
use function stripcslashes;
use function strlen;
use function strpos;
use function strspn;
use function strtoupper;
use function substr;
use function trim;

use const PREG_OFFSET_CAPTURE;

final readonly class OuterLevelSplitter
{
    /** the aliases of system.data_type_families that have a blank */
    private const string TYPE_OF_SEVERAL_WORDS = <<<'REGEX'
        /^(?:
            (?:BIGINT|INT|INT1|INTEGER|MEDIUMINT|SMALLINT|TINYINT)\s+(?:UN)?SIGNED
            | DOUBLE\s+PRECISION
            | (?:BINARY|NCHAR)\s+(?:LARGE\s+OBJECT|VARYING)
            | NATIONAL\s+CHAR(?:ACTER)?
            | CHAR(?:ACTER)?\s+(?:LARGE\s+OBJECT|VARYING)
        )\b/ix
        REGEX;

    public function asSubquery(string $sql): string
    {
        $length = strlen($sql);
        $end = 0;
        $position = 0;

        while ($position < $length) {
            $next = $this->afterBlank($sql, $position);

            if ($next === $position) {
                $next = $this->afterToken($sql, $position);
                $end = $sql[$position] === ';' ? $end : $next;
            }

            $position = $next;
        }

        return '(' . substr($sql, 0, $end) . "\n)";
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return list<string> trimmed parts
     */
    public function atCommas(string $text): array
    {
        if (trim($text) === '') {
            return [];
        }

        $parts = [];
        $start = 0;

        foreach ($this->outerPositions($text) as $position) {
            if ($text[$position] === ',') {
                $parts[] = trim(substr($text, $start, $position - $start));
                $start = $position + 1;
            }
        }

        $parts[] = trim(substr($text, $start));

        return $parts;
    }

    /**
     * @param list<string> $keywords in their order, for example ['PARTITION BY', 'ORDER BY', 'TTL', 'SETTINGS']
     *
     * @throws InvalidArgumentException
     *
     * @return array<string, string> the text after each keyword that exists, and the text before the first one under ''
     */
    public function atKeywords(string $text, array $keywords): array
    {
        $parts = [];
        $keyword = '';
        $start = 0;

        foreach ($this->outerPositions($text) as $position) {
            foreach ($keywords as $index => $next) {
                if (preg_match('/\G(?<!\w)' . $next . '(?!\w)/', $text, offset: $position) !== 1) {
                    continue;
                }

                $parts[$keyword] = trim(substr($text, $start, $position - $start));
                $keyword = $next;
                $start = $position + strlen($next);
                $keywords = array_slice($keywords, $index + 1);

                break;
            }
        }

        $parts[$keyword] = trim(substr($text, $start));

        return $parts;
    }

    /**
     * @return array{name: ?string, type: string} the name without its backticks, null for an element without a name
     */
    public function tupleElement(string $element): array
    {
        $matches = [];

        return (
            preg_match(self::TYPE_OF_SEVERAL_WORDS, $element) !== 1
            && preg_match('/^(?|`((?:[^`\\\\]|\\\\.)*)`|(\w+))\s+(\S.*)$/Ds', $element, $matches) === 1
                ? ['name' => stripcslashes($matches[1]), 'type' => $matches[2]]
                : ['name' => null, 'type' => $element]
        );
    }

    /**
     * @return null|array{name: string, arguments: ?string} null for a text that is no type, null arguments for a type without brackets
     */
    public function nameAndArguments(string $type): ?array
    {
        $matches = [];

        return (
            preg_match('/^(\w+)(?:\((.*)\))?$/Ds', $type, $matches) === 1
                ? ['name' => $matches[1], 'arguments' => $matches[2] ?? null]
                : null
        );
    }

    public function firstKeyword(string $sql): ?string
    {
        $length = strlen($sql);
        $position = 0;

        while ($position < $length) {
            $next = $this->afterBlank($sql, $position);

            if ($next === $position) {
                if ($sql[$position] !== '(') {
                    break;
                }

                $next++;
            }

            $position = $next;
        }

        $word = [];

        return preg_match('/\G[a-z]+/i', $sql, $word, offset: $position) === 1 ? strtoupper($word[0]) : null;
    }

    public function hasTextAfterSemicolon(string $sql): bool
    {
        $length = strlen($sql);
        $hasSemicolon = false;
        $position = 0;

        while ($position < $length) {
            $next = $this->afterBlank($sql, $position);

            if ($next === $position) {
                if ($sql[$position] === ';') {
                    $hasSemicolon = true;
                } elseif ($hasSemicolon) {
                    return true;
                }

                $next = $this->afterToken($sql, $position);
            }

            $position = $next;
        }

        return false;
    }

    /**
     * @return null|string the format name of a FORMAT clause at the end of the statement, outside brackets
     */
    public function formatClause(string $sql): ?string
    {
        $name = null;
        $depth = 0;
        $previous = '';
        $expectsName = false;

        foreach ($this->tokens($sql) as $piece) {
            $depth += str_contains('([{', $piece) ? 1 : (str_contains(')]}', $piece) ? -1 : 0);

            if ($name !== null && $piece === ';') {
                continue;
            }

            if ($name !== null && $depth === 0 && strtoupper($piece) === 'SETTINGS') {
                return $name;
            }

            $matches = [];
            $name =
                $expectsName && $depth === 0 && preg_match('/^`?(\w+)`?$/D', $piece, $matches) === 1
                    ? $matches[1]
                    : null;
            $expectsName = $depth === 0 && $previous !== '.' && strtoupper($piece) === 'FORMAT';
            $previous = $piece;
        }

        return $name;
    }

    /**
     * @return list<string> the statements between semicolons outside quotes and comments, each without its semicolon
     */
    public function atSemicolons(string $sql): array
    {
        $statements = [];
        $start = null;

        foreach ($this->tokens($sql) as $position => $piece) {
            if ($piece !== ';') {
                $start ??= $position;

                continue;
            }

            if ($start !== null) {
                $statements[] = trim(substr($sql, $start, $position - $start));
            }

            $start = null;
        }

        if ($start !== null) {
            $statements[] = trim(substr($sql, $start));
        }

        return $statements;
    }

    /**
     * @throws InvalidArgumentException
     */
    public function insideOuterBrackets(string $text): string
    {
        $start = null;

        foreach ($this->outerPositions($text) as $position) {
            if ($start === null && $text[$position] === '(') {
                $start = $position + 1;
            } elseif ($start !== null && $text[$position] === ')') {
                return substr($text, $start, $position - $start);
            }
        }

        throw new InvalidArgumentException(sprintf('ClickHouse text has no brackets: %s', $text));
    }

    private function afterBlank(string $sql, int $position): int
    {
        return match (substr($sql, $position, 2)) {
            '--', '# ', '#!' => $position + strcspn($sql, "\n", $position),
            '/*' => $this->afterBlockComment($sql, $position),
            default => $position + strspn($sql, " \t\n\r\f\v", $position),
        };
    }

    private function afterBlockComment(string $sql, int $position): int
    {
        $depth = 0;
        $matches = [];

        while (preg_match('~/\*|\*/~', $sql, $matches, PREG_OFFSET_CAPTURE, $position) === 1) {
            [$bracket, $start] = $matches[0];
            $position = $start + 2;
            $depth += $bracket === '/*' ? 1 : -1;

            if ($depth === 0) {
                return $position;
            }
        }

        return strlen($sql);
    }

    private function afterQuote(string $sql, int $position): int
    {
        $quote = $sql[$position++];
        $length = strlen($sql);

        while ($position < $length) {
            $position += strcspn($sql, '\\' . $quote, $position);

            if ($position < $length && $sql[$position] === $quote) {
                return $position + 1;
            }

            $position += 2;
        }

        return $length;
    }

    private function afterToken(string $sql, int $position): int
    {
        if (str_contains("'\"`", $sql[$position])) {
            return $this->afterQuote($sql, $position);
        }

        $tag = [];

        if (preg_match('/\G\$\w*\$/', $sql, $tag, offset: $position) === 1) {
            $end = strpos($sql, $tag[0], $position + strlen($tag[0]));

            return $end === false ? $position + 1 : $end + strlen($tag[0]);
        }

        // a word can hold a "$", and no heredoc starts there
        $word = [];

        return $position + (preg_match('/\G\w[\w$]*/', $sql, $word, offset: $position) === 1 ? strlen($word[0]) : 1);
    }

    /**
     * @return Generator<int, string> each token outside comments under its position, a quoted text or a heredoc as one
     */
    private function tokens(string $sql): Generator
    {
        $length = strlen($sql);
        $position = 0;

        while ($position < $length) {
            $next = $this->afterBlank($sql, $position);

            if ($next === $position) {
                $next = $this->afterToken($sql, $position);

                yield $position => substr($sql, $position, $next - $position);
            }

            $position = $next;
        }
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return Generator<int, int> each position outside quotes and brackets, and both brackets of an outer pair
     */
    private function outerPositions(string $text): Generator
    {
        $depth = 0;
        $quote = null;
        $length = strlen($text);

        for ($position = 0; $position < $length && $depth >= 0; $position++) {
            $character = $text[$position];

            if ($quote !== null) {
                if ($character === '\\') {
                    $position++;
                } elseif ($character === $quote) {
                    $quote = null;
                }

                continue;
            }

            switch ($character) {
                case "'":
                case '`':
                    $quote = $character;

                    break;
                case '(':
                case '[':
                case '{':
                    if ($depth++ === 0) {
                        yield $position;
                    }

                    break;
                case ')':
                case ']':
                case '}':
                    if (--$depth === 0) {
                        yield $position;
                    }

                    break;
                default:
                    if ($depth === 0) {
                        yield $position;
                    }
            }
        }

        if ($depth !== 0 || $quote !== null) {
            throw new InvalidArgumentException(sprintf(
                'ClickHouse text has a bracket or a quote without its pair: %s',
                $text,
            ));
        }
    }
}
