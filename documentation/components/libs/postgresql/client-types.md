# Type System

[DOC_LINK:/documentation/components/libs/postgresql.md]

[TOC]

The client handles type conversion between PHP and PostgreSQL in two directions:

- Parameter binding: converts PHP values to the PostgreSQL format for query execution
- Result casting: converts PostgreSQL results back to PHP types

## Result Casting

In a fetch, PostgreSQL returns all values as strings. The client automatically casts unambiguous types to
their
native PHP equivalents:

| PostgreSQL Type | PHP Type          | Notes                                                 |
|-----------------|-------------------|-------------------------------------------------------|
| BOOL            | `bool`            | `'t'` → `true`, `'f'` → `false`                       |
| INT2, INT4      | `int`             | smallint, integer                                     |
| INT8            | `int` or `string` | `int` on 64-bit, `string` on 32-bit to avoid overflow |
| FLOAT4, FLOAT8  | `float`           | Handles `Infinity`, `-Infinity`, `NaN`                |
| BYTEA           | `string`          | Decoded binary data                                   |
| T[]             | `array`           | Each element is read as its type                      |
| Everything else | `string`          | for example JSON, UUID, dates                         |

Why only these types? Types like JSON, UUID, and timestamps have multiple valid PHP representations.
Rather than choosing one, the client returns them as strings, letting you parse them as needed:

```php
<?php

use function Flow\PostgreSql\DSL\{pgsql_client, pgsql_connection};

$client = pgsql_client(pgsql_connection('host=localhost dbname=mydb'));

// JSON comes back as string - parse it yourself
$row = $client->fetch('SELECT metadata FROM events WHERE id = $1', [1]);
$metadata = json_decode($row['metadata'], associative: true);

// UUID comes back as string
$row = $client->fetch('SELECT id FROM users WHERE email = $1', ['john@example.com']);
$uuid = $row['id'];  // '550e8400-e29b-41d4-a716-446655440000'

// Timestamps come back as strings
$row = $client->fetch('SELECT created_at FROM users WHERE id = $1', [1]);
$createdAt = new \DateTimeImmutable($row['created_at']);
```

## Parameter Binding

PHP values are converted automatically at parameter binding:

| PHP Type             | PostgreSQL Type           | Notes                                                                             |
|----------------------|---------------------------|-----------------------------------------------------------------------------------|
| `string`             | TEXT                      | Default for strings                                                               |
| `int`                | BIGINT (INT8)             |                                                                                   |
| `float`              | DOUBLE PRECISION (FLOAT8) |                                                                                   |
| `bool`               | BOOLEAN                   | `true` → `'t'`, `false` → `'f'`                                                   |
| `null`               | NULL                      |                                                                                   |
| `\DateTimeInterface` | TIMESTAMP                 | Normalized to UTC. Use `typed()` with `ValueType::TIMESTAMPTZ` to keep the offset |
| `array`              | Ambiguous                 | Use `typed()` to specify JSON or ARRAY                                            |

### The Array Ambiguity

Plain arrays cannot be bound directly because PostgreSQL has both JSON and native ARRAY types:

```php
<?php

// This will throw ValueConversionException
$client->execute('INSERT INTO events (data) VALUES ($1)', [['key' => 'value']]);
// Error: Cannot determine array type - use typed() to specify JSON or ARRAY

// Use typed() to be explicit
use function Flow\PostgreSql\DSL\typed;
use Flow\PostgreSql\Client\Types\ValueType;

// As JSON
$client->execute(
    'INSERT INTO events (data) VALUES ($1)',
    [typed(['key' => 'value'], ValueType::JSON)]
);

// As PostgreSQL array
$client->execute(
    'INSERT INTO tags (names) VALUES ($1)',
    [typed(['php', 'postgresql'], ValueType::TEXT_ARRAY)]
);
```

## Explicit Type Hints with typed()

If automatic detection is not sufficient, use `typed()` to give the exact PostgreSQL type:

```php
<?php

use function Flow\PostgreSql\DSL\{
    pgsql_client, pgsql_connection, typed,
    value_type_uuid, value_type_json, value_type_date, value_type_int4_array
};

$client = pgsql_client(pgsql_connection('host=localhost dbname=mydb'));

// UUID - string that should be treated as UUID
$client->fetch(
    'SELECT * FROM users WHERE id = $1',
    [typed('550e8400-e29b-41d4-a716-446655440000', value_type_uuid())]
);

// JSON - array to be sent as JSON
$client->execute(
    'INSERT INTO events (payload) VALUES ($1)',
    [typed(['event' => 'login', 'user_id' => 42], value_type_json())]
);

// DATE - DateTime that should be DATE, not TIMESTAMP
$client->fetch(
    'SELECT * FROM events WHERE date = $1',
    [typed(new \DateTimeImmutable('2024-01-15'), value_type_date())]
);

// Integer array
$client->execute(
    'INSERT INTO scores (values) VALUES ($1)',
    [typed([100, 200, 300], value_type_int4_array())]
);
```

You can also use the `ValueType` enum directly:

```php
<?php

use function Flow\PostgreSql\DSL\typed;
use Flow\PostgreSql\Client\Types\ValueType;

$client->execute(
    'INSERT INTO events (payload) VALUES ($1)',
    [typed(['event' => 'login'], ValueType::JSON)]
);
```

### Type DSL Functions

| DSL Function                                  | PostgreSQL Type  | Use Case                       |
|-----------------------------------------------|------------------|--------------------------------|
| String types                                  |                  |                                |
| `value_type_text()`                           | TEXT             | Text strings                   |
| `value_type_varchar()`                        | VARCHAR          | Variable-length strings        |
| `value_type_char()`                           | CHAR             | Fixed-length strings           |
| Integer types                                 |                  |                                |
| `value_type_int2()` / `value_type_smallint()` | SMALLINT         | Small integers                 |
| `value_type_int4()` / `value_type_integer()`  | INTEGER          | Standard integers              |
| `value_type_int8()` / `value_type_bigint()`   | BIGINT           | Large integers                 |
| Floating point types                          |                  |                                |
| `value_type_float4()` / `value_type_real()`   | REAL             | Single precision floats        |
| `value_type_float8()` / `value_type_double()` | DOUBLE PRECISION | Double precision floats        |
| `value_type_numeric()`                        | NUMERIC          | Arbitrary precision numbers    |
| `value_type_money()`                          | MONEY            | Currency amounts               |
| Boolean type                                  |                  |                                |
| `value_type_bool()` / `value_type_boolean()`  | BOOLEAN          | True/false values              |
| Binary types                                  |                  |                                |
| `value_type_bytea()`                          | BYTEA            | Binary data                    |
| `value_type_bit()`                            | BIT              | Bit strings                    |
| `value_type_varbit()`                         | VARBIT           | Variable-length bit strings    |
| Date/time types                               |                  |                                |
| `value_type_date()`                           | DATE             | Dates without time             |
| `value_type_time()`                           | TIME             | Time without timezone          |
| `value_type_timetz()`                         | TIMETZ           | Time with timezone             |
| `value_type_timestamp()`                      | TIMESTAMP        | Timestamp without timezone     |
| `value_type_timestamptz()`                    | TIMESTAMPTZ      | Timestamp with timezone        |
| `value_type_interval()`                       | INTERVAL         | Time intervals                 |
| JSON types                                    |                  |                                |
| `value_type_json()`                           | JSON             | JSON data                      |
| `value_type_jsonb()`                          | JSONB            | Binary JSON data               |
| UUID type                                     |                  |                                |
| `value_type_uuid()`                           | UUID             | Universally unique identifiers |
| Network types                                 |                  |                                |
| `value_type_inet()`                           | INET             | IPv4/IPv6 addresses            |
| `value_type_cidr()`                           | CIDR             | Network addresses              |
| `value_type_macaddr()`                        | MACADDR          | MAC addresses                  |
| `value_type_macaddr8()`                       | MACADDR8         | MAC addresses (EUI-64)         |
| Other types                                   |                  |                                |
| `value_type_xml()`                            | XML              | XML data                       |
| `value_type_oid()`                            | OID              | Object identifiers             |
| Array types                                   |                  |                                |
| `value_type_text_array()`                     | TEXT[]           | Array of strings               |
| `value_type_int4_array()`                     | INTEGER[]        | Array of integers              |
| `value_type_int8_array()`                     | BIGINT[]         | Array of big integers          |
| `value_type_float8_array()`                   | FLOAT8[]         | Array of floats                |
| `value_type_bool_array()`                     | BOOLEAN[]        | Array of booleans              |
| `value_type_uuid_array()`                     | UUID[]           | Array of UUIDs                 |
| `value_type_json_array()`                     | JSON[]           | Array of JSON                  |
| `value_type_jsonb_array()`                    | JSONB[]          | Array of JSONB                 |

## Built-in Value Converters

The client includes converters for all common PostgreSQL types. Each converter writes a PHP value with
`toDatabase()` and reads the text of PostgreSQL with `fromDatabase()`:

| Converter            | PostgreSQL Types                                                                                                       | PHP Input Types                                             |
|----------------------|------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------|
| StringConverter      | TEXT, VARCHAR, CHAR, BPCHAR, MACADDR, MONEY, INET, CIDR, INT4RANGE, INT8RANGE, NUMRANGE, TSRANGE, TSTZRANGE, DATERANGE | `string`, or a value of the [table below](#converter-notes) |
| XmlConverter         | XML                                                                                                                    | `string`                                                    |
| IntegerConverter     | INT2, INT4, OID                                                                                                        | `int`                                                       |
| Int8Converter        | INT8                                                                                                                   | `int`                                                       |
| FloatConverter       | FLOAT4, FLOAT8                                                                                                         | `float`                                                     |
| BooleanConverter     | BOOL                                                                                                                   | `bool`                                                      |
| TimestampConverter   | TIMESTAMP                                                                                                              | `\DateTimeInterface` (UTC)                                  |
| TimestampTzConverter | TIMESTAMPTZ                                                                                                            | `\DateTimeInterface`                                        |
| DateConverter        | DATE                                                                                                                   | `\DateTimeInterface`                                        |
| TimeConverter        | TIME                                                                                                                   | `\DateTimeInterface`, `\DateInterval`                       |
| TimeTzConverter      | TIMETZ                                                                                                                 | `\DateTimeInterface`, `\DateInterval`                       |
| UuidConverter        | UUID                                                                                                                   | `string`                                                    |
| JsonConverter        | JSON, JSONB                                                                                                            | `array`, `string`, `int`, `float`, `\Stringable`            |
| ByteaConverter       | BYTEA                                                                                                                  | `string` (binary)                                           |
| IntervalConverter    | INTERVAL                                                                                                               | `\DateInterval`, `string`                                   |
| NumericConverter     | NUMERIC                                                                                                                | `string`, `int`, `float`                                    |
| ArrayConverter       | an array of any type, for example INT4[]                                                                               | a list, or an array literal                                 |

### Extension Type Converters

The client also reads and writes these extension types, with no registration:

| Converter       | PostgreSQL Types                              | PHP Value                   | Flow Type              |
|-----------------|-----------------------------------------------|-----------------------------|------------------------|
| HstoreConverter | hstore                                        | `array<string, ?string>`    | `map<string, ?string>` |
| VectorConverter | vector, halfvec                               | `list<float>`               | `list<float>`          |
| StringConverter | citext, ltree, sparsevec, geometry, geography | `string`, the database text | `string`               |

- `hstore`: PHP turns a numeric key into an integer key, so `"1"=>"x"` gives `[1 => 'x']`. An integer key is written
  as its text.
- `sparsevec` stays the text `{1:1,3:2}/5`. `geometry` and `geography` stay the hex EWKB text.
- An array of these types (`hstore[]`, `citext[]`) is read and written element by element.

### Converter Notes

- Every converter sends a string as it is. `ByteaConverter` is the exception: it encodes the string as hex.
- FloatConverter: Handles special PostgreSQL float values (`Infinity`, `-Infinity`, `NaN`)
- NumericConverter: Preserves precision as string to avoid floating-point errors
- ArrayConverter: Writes and reads each element with the converter of the element type. `null` elements become
  PostgreSQL `NULL`. An array with keys throws `ValueConversionException`.

```php
<?php

use Flow\PostgreSql\Client\Types\ValueType;

use function Flow\PostgreSql\DSL\typed;

$client->fetchScalar('SELECT $1::int4[]', [typed([1, null, 3], ValueType::INT4_ARRAY)]); // [1, null, 3]
$client->fetchScalar('SELECT $1::int4[]', [typed('{1,2}', ValueType::INT4_ARRAY)]);      // [1, 2]
$client->fetchScalar('SELECT $1::int4[]', [typed(['a' => 1], ValueType::INT4_ARRAY)]);   // ValueConversionException
```

StringConverter gives a value that is not a string to the converter of its natural type:

| PHP value              | Text                                     | Written by the converter of |
|------------------------|------------------------------------------|-----------------------------|
| `true`, `false`        | `'t'`, `'f'`                             | `bool`                      |
| `42`                   | `'42'`                                   | `int8`                      |
| `1.5`                  | `'1.5'`                                  | `float8`                    |
| `\DateTimeInterface`   | `'2026-01-02 03:04:05.000000'`           | `timestamp`                 |
| `\DateInterval`        | `'03:04:05'`                             | `time`                      |
| an array               | `'{"a":1}'`                              | `jsonb`                     |
| an enum, `\Stringable` | the backed value or the name, the string | -                           |

PostgreSQL judges the text. `typed(5, ValueType::INET)` in `SELECT $1::inet` throws `QueryException`:

```
Query execution failed [22P02]: Invalid data format or value in parameter $1. SQL: SELECT $1::inet
```

## Custom ValueConverters

Implement `ValueConverter` to change how a PostgreSQL type is written and read:

```php
<?php

use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\Types\Type;

use function Flow\Types\DSL\{type_instance_of, type_string};

final readonly class Money
{
    public function __construct(
        public int $cents,
    ) {}
}

final readonly class CustomMoneyConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return ['numeric'];
    }

    public function toDatabase(mixed $value): ?string
    {
        if ($value === null || is_string($value)) {
            return $value;
        }

        return number_format(type_instance_of(Money::class)->assert($value)->cents / 100, 2, '.', '');
    }

    public function fromDatabase(string $value): string
    {
        return $value;
    }

    public function flowType(): Type
    {
        return type_string();
    }

    public function keepsText(): bool
    {
        return true;
    }
}
```

| Method                 | Used for                                                                                          |
|------------------------|---------------------------------------------------------------------------------------------------|
| `supportedTypeNames()` | the type names that the converter serves, as in `pg_type.typname`                                 |
| `toDatabase()`         | a value of `typed()`, and every value that the PostgreSQL adapter writes to a column of the type  |
| `fromDatabase()`       | every value of the type in `fetch*()`, `stream()` and `cursor()`                                  |
| `flowType()`           | the type of the column in a Flow schema of the PostgreSQL adapter                                 |
| `keepsText()`          | If `fromDatabase()` returns its argument, return `true`. The client then skips `fromDatabase()`   |

`toDatabase()` gets a PHP value of the type, or a string that is already PostgreSQL text. Return such a string as it
is. `fromDatabase()` never gets `NULL`.

`ValueType::typeName()` gives the name of a built-in type:

```php
<?php

use Flow\PostgreSql\Client\Types\ValueType;

ValueType::JSONB->typeName();      // 'jsonb'
ValueType::INT4_ARRAY->typeName(); // '_int4'
```

## Registering Custom Converters

Add converters at the creation of the client:

```php
<?php

use Flow\PostgreSql\Client\Types\ValueConverters;

use function Flow\PostgreSql\DSL\{pgsql_client, pgsql_connection};

// Create converters with defaults + register a custom one
$converters = ValueConverters::create();
$converters->register(new CustomMoneyConverter());

$client = pgsql_client(
    pgsql_connection('host=localhost dbname=mydb'),
    valueConverters: $converters,
);
```

Or on a client that exists:

```php
<?php

$client->converters()->register(new CustomMoneyConverter());
```

## ValueConverters Registry

The `ValueConverters` class manages type converters:

```php
<?php

use Flow\PostgreSql\Client\Types\{ValueConverters, ValueType};

// Create with the default converters
$converters = ValueConverters::create();

// Register a custom converter (mutates the registry in place)
$converters->register(new CustomMoneyConverter());

// Check if a converter is registered for a type name
if ($converters->has('uuid')) {
    // UUID converter is registered
}

// Get the converter of a type, by case or by type name
$converter = $converters->forValueType(ValueType::JSONB);
$converter = $converters->forTypeName('hstore');
$converter = $converters->forTypeName('_hstore'); // ArrayConverter for hstore[]

// Names of all types with a registered converter
$names = $converters->typeNames();

// Remove a converter, by case or by type name
$converters->unregister(ValueType::MONEY);
$converters->unregister('hstore');
```

- `register()` replaces the converter of any type, for the write and the read. The last registration for a name wins.
- `forTypeName()` always gives a converter. A type with no registered converter, for example `tsvector`, gets the
  default text converter: the client returns its text.
- The key is the bare type name, so two types with one name in two schemas share one converter.

### Replacing the text converter

A converter for `text` gets every value of a `text` column and every parameter without `typed()`:

```php
<?php

use Flow\PostgreSql\Client\Types\Converter\StringConverter;
use Flow\PostgreSql\Client\Types\{ValueConverter, ValueConverters};
use Flow\Types\Type;

use function Flow\Types\DSL\type_string;

final readonly class TrimmedTextConverter implements ValueConverter
{
    private StringConverter $default;

    public function __construct(ValueConverters $converters)
    {
        $this->default = new StringConverter($converters);
    }

    public function supportedTypeNames(): array
    {
        return ['text'];
    }

    public function toDatabase(mixed $value): ?string
    {
        return is_string($value) ? trim($value) : $this->default->toDatabase($value);
    }

    public function fromDatabase(string $value): string
    {
        return $value;
    }

    public function flowType(): Type
    {
        return type_string();
    }

    public function keepsText(): bool
    {
        return true;
    }
}

$client->converters()->register(new TrimmedTextConverter($client->converters()));
```

It serves only the names that it lists. `varchar`, `citext` and the other names of `StringConverter` keep the default
text converter. A type with no registered converter, for example a user enum, keeps it too.

## Extension Types

`hstore`, `citext`, `ltree`, the pgvector types and the PostGIS types need no setup, see
[Extension Type Converters](#extension-type-converters):

```php
<?php

// items: tags hstore, history hstore[], email citext
$client->fetchAll('SELECT tags, history, email FROM items');
// [['tags' => ['size' => null, 'color' => 'red'], 'history' => [['a' => '1']], 'email' => 'Alice@Example.com']]
```

A type of your own with one of these names is not an extension value. Remove the converter, or register yours.
Each line alone makes the client read and write `vector` as text:

```php
<?php

use Flow\PostgreSql\Client\Types\Converter\StringConverter;

$client->converters()->unregister('vector');
$client->converters()->register(new StringConverter($client->converters(), 'vector'));
```

A value that the converter cannot read throws `ValueConversionException`:

```
Cannot read "(1,2)" as the PostgreSQL type "vector". Flow reads "vector" as a pgvector value. For another type with this name, call $client->converters()->unregister('vector') or register a converter of your own.
```

### A type of your own

The client returns every other type, for example a user enum, as the text that PostgreSQL sends. Implement
`ValueConverter` and register it for the type name. The converter then gives the PHP value on every read and
the database text on every write.

```php
<?php

use Flow\PostgreSql\Client\Types\ValueConverter;
use Flow\Types\Type;

use function Flow\Types\DSL\{type_enum, type_optional, type_string};

enum Mood: string
{
    case HAPPY = 'happy';
    case SAD = 'sad';
}

final class MoodConverter implements ValueConverter
{
    public function supportedTypeNames(): array
    {
        return ['mood'];
    }

    public function toDatabase(mixed $value): ?string
    {
        return $value instanceof Mood ? $value->value : type_optional(type_string())->assert($value);
    }

    public function fromDatabase(string $value): Mood
    {
        return Mood::from($value);
    }

    public function flowType(): Type
    {
        return type_enum(Mood::class);
    }

    public function keepsText(): bool
    {
        return false;
    }
}
```

```php
<?php

// items: mood mood, moods mood[]
$client->fetchAll('SELECT mood, moods FROM items');
// [['mood' => 'happy', 'moods' => ['happy', 'sad']]]

$client->converters()->register(new MoodConverter());

$client->fetchAll('SELECT mood, moods FROM items');
// [['mood' => Mood::HAPPY, 'moods' => [Mood::HAPPY, Mood::SAD]]]
```

An array of the type (`mood[]`) is read and written element by element with the same converter.

## Pre-converted Parameters

`execute()` runs a converter for each parameter. Parameters that are already in the text form of PostgreSQL can skip that step:
wrap the whole list in `converted_parameters()` and every value is sent as it is.

```php
<?php

use function Flow\PostgreSql\DSL\converted_parameters;

$client->execute(
    'INSERT INTO users (id, created_at, tags) VALUES ($1, $2, $3)',
    converted_parameters(['1', '2024-01-01 00:00:00+00', '{a,b}']),
);
```

Bulk writes use it to resolve the converter of each column once, not once for each value:

```php
<?php

use function Flow\PostgreSql\DSL\{bulk_insert, converted_parameters, value_type_int8, value_type_timestamptz};

$converters = $client->converters();
$id = $converters->forValueType(value_type_int8());
$createdAt = $converters->forValueType(value_type_timestamptz());

$values = [];

foreach ($users as $user) {
    $values[] = $id->toDatabase($user->id);               // '42'
    $values[] = $createdAt->toDatabase($user->createdAt); // '2024-01-01 10:00:00.000000+00:00'
}

$client->execute(bulk_insert('users', ['id', 'created_at'], count($users)), converted_parameters($values));
```

- Each value is a `string`, or `null` for SQL `NULL`, bound by position to `$1`, `$2`, ...
- Nothing is converted or validated. Registered converters are skipped. A value that PostgreSQL cannot parse for its
  column fails the query with a `QueryException` (SQLSTATE `22P02`).
- Only `execute()` accepts it.

## PostgreSQL Type Reference

PostgreSQL types are identified by OID (Object ID). The `ValueType` enum exposes the common OIDs used by the
client's converters and by `typed()`:

```php ignore
<?php

use Flow\PostgreSql\Client\Types\ValueType;

// Scalar types
ValueType::TEXT      // 25
ValueType::INT4      // 23
ValueType::INT8      // 20
ValueType::FLOAT8    // 701
ValueType::BOOL      // 16
ValueType::BYTEA     // 17

// Date/time types
ValueType::TIMESTAMP   // 1114
ValueType::TIMESTAMPTZ // 1184
ValueType::DATE        // 1082
ValueType::TIME        // 1083
ValueType::INTERVAL    // 1186

// Special types
ValueType::UUID      // 2950
ValueType::JSON      // 114
ValueType::JSONB     // 3802
ValueType::NUMERIC   // 1700
ValueType::MONEY     // 790

// Array types
ValueType::TEXT_ARRAY // 1009
ValueType::INT4_ARRAY // 1007
ValueType::UUID_ARRAY // 2951
```

## Handling NULL Values

NULL handling is consistent across all operations:

```php
<?php

// NULL in parameters
$client->execute(
    'INSERT INTO users (name, bio) VALUES ($1, $2)',
    ['John', null]  // bio will be NULL
);

// NULL in results
$user = $client->fetch('SELECT * FROM users WHERE id = $1', [1]);
if ($user['bio'] === null) {
    echo "No bio set";
}

// Typed NULL (when type matters for schema validation)
$client->execute(
    'INSERT INTO events (metadata) VALUES ($1)',
    [typed(null, ValueType::JSON)]
);
```
