---
seo_title: 'Import a CSV file in Symfony with Messenger, without a timeout'
seo_description: 'Upload a large CSV file in Symfony, validate and import it in a Messenger worker and show the user how it went.'
group: Importing data
actions: [Import]
tags: [CSV, Symfony, PostgreSQL, S3]
problem: 'The upload times out before the import ends'
proof_label: '100,000 rows, time the user waits'
proof_before: '106s'
proof_after: '0.15s'
published: '2026-12-24'
updated: '2026-12-24'
examples: [writing/postgresql/upsert, writing/branch]
work_shop:
  listing: symfony-backoffice
  text: 'Seven CSV imports with an upload page, a Messenger worker, files in S3 and a list of imports with their status.'
  image: images/work-shop/symfony-backoffice-import.png
---

# Import a CSV file in Symfony with Messenger

Let's say the back office of our shop has an "Import orders" button.
Somebody uploads a CSV file with a hundred thousand orders, and we need to put them into the `orders` table and tell them how it went.

Doesn't look like a complicated task, right?

> The code in this guide needs a Symfony application, a database and a worker, so it doesn't run in the playground. Run it in your project.

## Import the CSV file in the controller

The import everybody writes first: read a row from the uploaded file, insert a row.

```php ignore
<?php

declare(strict_types=1);

namespace App\Controller;

use Doctrine\DBAL\Connection;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Routing\Attribute\Route;

final class ImportController
{
    #[Route('/orders/import', name: 'orders_import', methods: ['POST'])]
    public function upload(Request $request, Connection $database): Response
    {
        $file = fopen($request->files->get('orders')->getPathname(), 'r');
        fgetcsv($file, escape: '');

        while (($row = fgetcsv($file, escape: '')) !== false) {
            $database->executeStatement(
                'INSERT INTO orders (id, email, country, amount, created_at) VALUES (?, ?, ?, ?, ?)',
                $row,
            );
        }

        fclose($file);

        return new Response('Imported');
    }
}
```

It works, as long as the file is small.

## Why the upload ends with a 504 Gateway Time-out

For a hundred thousand orders the request takes 106 seconds. By default nginx waits only 60 seconds for PHP, so the user sees this:

```text
504 Gateway Time-out
```

- Nobody knows how many orders are already in the table.
- The user tries again, and the import stops at the first order, because it's already there.
- One wrong line in the middle of the file stops it too, and the user doesn't know which one.

So the controller should only keep the file and answer. The import runs in a Messenger worker, and the page shows its status.

## Keep the file and send a message

Flow needs PHP 8.5 or newer.

```bash
composer require flow-php/etl flow-php/etl-adapter-csv flow-php/etl-adapter-json flow-php/etl-adapter-postgresql
composer require flow-php/symfony-postgresql-bundle flow-php/symfony-filesystem-bundle flow-php/filesystem-async-aws-bridge
```

The [filesystem bundle](/documentation/components/bridges/symfony-filesystem-bundle) gives us an S3 bucket as `imports`, and the [PostgreSQL bundle](/documentation/components/bridges/symfony-postgresql-bundle) gives us the database client.
Here we look only at the import. The configuration, the tables and the `Imports` class, which saves the status of every import, are up to you, or you can take them from the [Symfony Backoffice Blueprint](/work-shop/blueprints/symfony-backoffice/).

PHP deletes an uploaded file at the end of the request, so the controller first copies it to S3. Then it saves the import and sends the message:

```php ignore tab="ImportController.php"
<?php

declare(strict_types=1);

namespace App\Controller;

use function Flow\Filesystem\DSL\path;
use App\Database\Imports;
use App\Message\ImportOrders;
use Flow\Bridge\Symfony\FilesystemBundle\Attribute\AsFilesystem;
use Flow\Filesystem\Filesystem;
use Symfony\Component\HttpFoundation\File\UploadedFile;
use Symfony\Component\HttpFoundation\JsonResponse;
use Symfony\Component\HttpKernel\Attribute\MapUploadedFile;
use Symfony\Component\HttpKernel\Exception\NotFoundHttpException;
use Symfony\Component\Messenger\MessageBusInterface;
use Symfony\Component\Routing\Attribute\Route;
use Symfony\Component\Routing\Requirement\Requirement;
use Symfony\Component\Security\Http\Attribute\IsGranted;
use Symfony\Component\Uid\Uuid;
use Symfony\Component\Validator\Constraints\File;

#[IsGranted('ROLE_ORDERS_IMPORT')]
final class ImportController
{
    public function __construct(
        private readonly Imports $imports,
        #[AsFilesystem(mount: 'imports')]
        private readonly Filesystem $files,
    ) {}

    #[Route('/orders/import', name: 'orders_import', methods: ['POST'])]
    public function upload(
        #[MapUploadedFile(new File(maxSize: '100M', extensions: ['csv' => ['text/csv', 'text/plain']]))]
        UploadedFile $orders,
        MessageBusInterface $bus,
    ): JsonResponse {
        $importId = Uuid::v7()->toRfc4122();
        $path = path("imports://orders/{$importId}.csv");

        $this->files->writeTo($path)->fromResource(fopen($orders->getPathname(), 'r'))->close();
        $this->imports->create($importId, $orders->getClientOriginalName());
        $bus->dispatch(new ImportOrders($importId, $path));

        return new JsonResponse(['import' => $importId], JsonResponse::HTTP_ACCEPTED);
    }

    #[Route('/orders/import/{importId}', name: 'orders_import_status', requirements: ['importId' => Requirement::UUID], methods: ['GET'])]
    public function status(string $importId): JsonResponse
    {
        return new JsonResponse($this->imports->find($importId) ?? throw new NotFoundHttpException());
    }
}
```

```php ignore tab="ImportOrders.php"
<?php

declare(strict_types=1);

namespace App\Message;

use Flow\Filesystem\Path;

final readonly class ImportOrders
{
    public function __construct(
        public string $importId,
        public Path $path,
    ) {}
}
```

Only a user with `ROLE_ORDERS_IMPORT` can upload a file. PHP takes a very short CSV file for plain text, so we allow `text/plain` too.

## Validate and import the CSV file in a Messenger handler

The handler runs the import and saves how it went. The import itself is one Flow pipeline:

```php ignore tab="OrderImporter.php"
<?php

declare(strict_types=1);

namespace App\Import;

use function Flow\ETL\Adapter\CSV\from_csv;
use function Flow\ETL\Adapter\JSON\to_json_lines;
use function Flow\ETL\Adapter\PostgreSql\{pgsql_insert_options, to_pgsql_table};
use function Flow\ETL\DSL\{
    analyze,
    data_frame,
    datetime_schema,
    float_schema,
    int_schema,
    not,
    overwrite,
    ref,
    schema,
    str_schema,
    to_branch,
};
use function Flow\Filesystem\DSL\path;
use Flow\Bridge\Symfony\FilesystemBundle\Attribute\AsFilesystem;
use Flow\ETL\Runtime\Metrics\Report;
use Flow\Filesystem\{Filesystem, Path};
use Flow\PostgreSql\Client\Client;

final readonly class OrderImporter
{
    public function __construct(
        private Client $client,
        #[AsFilesystem(mount: 'imports')]
        private Filesystem $files,
    ) {}

    public function import(Path $path): Report
    {
        $schema = schema(
            int_schema('id'),
            str_schema('email'),
            str_schema('country'),
            float_schema('amount'),
            datetime_schema('created_at'),
        );
        $knownCountry = ref('country')->isIn(['PL', 'US', 'DE', 'FR', 'GB']);
        $broken = path("imports://broken/{$path->filename()}.jsonl");

        return $this->client->transaction(fn(): Report => data_frame()
            ->read(from_csv($path, filesystem: $this->files)->withSchema($schema))
            ->match($schema)
            ->write(to_branch(not($knownCountry), to_json_lines($broken, $this->files)->saveMode(overwrite())))
            ->filter($knownCountry)
            ->dropDuplicates(ref('id'))
            ->write(to_pgsql_table($this->client, 'orders')->withInsertOptions(pgsql_insert_options(
                conflictColumns: ['id'],
            )))
            ->run(analyze: analyze()));
    }
}
```

```php ignore tab="ImportOrdersHandler.php"
<?php

declare(strict_types=1);

namespace App\MessageHandler;

use App\Database\Imports;
use App\Import\OrderImporter;
use App\Message\ImportOrders;
use Symfony\Component\Messenger\Attribute\AsMessageHandler;
use Throwable;

#[AsMessageHandler]
final readonly class ImportOrdersHandler
{
    public function __construct(
        private OrderImporter $importer,
        private Imports $imports,
    ) {}

    public function __invoke(ImportOrders $message): void
    {
        try {
            $report = $this->importer->import($message->path);
            $this->imports->markCompleted($message->importId, $report->statistics()->totalRows());
        } catch (Throwable $error) {
            $this->imports->markFailed($message->importId, $error->getMessage());
        }
    }
}
```

The file comes from a user, so we check it before it gets to the `orders` table:

- [`withSchema`](/documentation/components/core/schema) and `match` check the columns and the types.
- [`to_branch`](/documentation/api/namespace/flow.etl.dsl/#function_to_branch) takes the orders with a country that we don't know, and writes them to a separate file.
- `dropDuplicates` keeps the first one when the file has the same order twice.

The rest is an upsert: new orders are inserted, and the ones that are already there are updated. So the user can fix the file and upload it again.
Flow doesn't read the whole file at once, and it sends the orders to the database in batches.

## Tell the user what went wrong

Let's upload a file with a thousand orders, and one of them has the country `XX`. The status action returns:

```json
{"filename": "orders.csv", "status": "completed", "rows_imported": 999, "error_message": null}
```

The missing order is in `broken/`, in the same bucket:

```json
{"id": 12, "email": "customer12@example.com", "country": "XX", "amount": 1.3, "created_at": "2023-11-14T22:25:20+00:00"}
```

And when somebody typed `free` as the amount, the line doesn't match the schema. The import is one transaction, so nothing is imported, and `error_message` says which line to fix:

```text
Corrupted record at offset 359, line 8, of imports://orders/01a2a647-333a-7d01-bf36-37bc42ed54ec.csv: column "amount": could not convert 'free' (string) to float
```

## How long does a CSV import take in Symfony

PHP 8.5, `memory_limit=128M`, a hundred thousand orders with five columns, PostgreSQL and S3 storage in Docker:

| Code                        | The user waits | The import takes | Peak memory of the worker |
|-----------------------------|----------------|------------------|---------------------------|
| `INSERT` in the controller  | 106s           | 106s             | -                         |
| Flow in a Messenger handler | 0.15s          | 1.7s             | 83Mb                      |
| Flow, the same file again   | 0.15s          | 1.9s             | 83Mb                      |

The import is about sixty times faster, but the user notices the other column first: the page answers at once.

## Where to go from here

For MySQL or Doctrine, read [import a CSV file into MySQL or PostgreSQL](/guides/import-csv-file-into-mysql-or-postgresql-in-php).
To see which request started which import, read [Symfony Messenger monitoring](/guides/symfony-messenger-monitoring).
The other direction is in [stream a large CSV download in Symfony](/guides/stream-large-csv-download-in-symfony).
