<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\IO\Extractor\File;

use Flow\ETL\Foundation\Exception\InferredSchemaException;
use Flow\ETL\IO\Extractor\File\DerivedSchema;
use Flow\ETL\Tests\FlowTestCase;
use PHPUnit\Framework\Attributes\DoesNotPerformAssertions;

use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class DerivedSchemaTest extends FlowTestCase
{
    #[DoesNotPerformAssertions]
    public function test_a_file_of_the_derived_schema_passes(): void
    {
        new DerivedSchema(schema(int_schema('id')), 'memory://a.floe')->refuseDivergence(
            'memory://b.floe',
            schema(int_schema('id')),
        );
    }

    public function test_a_file_of_another_schema_is_refused_naming_both_files(): void
    {
        $this->expectException(InferredSchemaException::class);
        $this->expectExceptionMessageIsOrContains('memory://b.floe');

        new DerivedSchema(schema(int_schema('id')), 'memory://a.floe')->refuseDivergence(
            'memory://b.floe',
            schema(str_schema('name')),
        );
    }

    public function test_normalize_round_trips(): void
    {
        $derived = new DerivedSchema(schema(int_schema('id'), str_schema('name')), 'memory://a.floe');

        static::assertSame('memory://a.floe', $derived->normalize()['derived_from']);
        static::assertEquals($derived, DerivedSchema::fromArray($derived->normalize()));
    }
}
