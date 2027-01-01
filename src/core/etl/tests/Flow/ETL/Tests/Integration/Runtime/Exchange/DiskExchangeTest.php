<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Integration\Runtime\Exchange;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Runtime\ErrorHandler\IgnoreError;
use Flow\ETL\Runtime\Exchange\DiskExchange;
use Flow\ETL\Runtime\Exchange\PlainCipher;
use Flow\ETL\Runtime\Exchange\SodiumCipher;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\ETL\Values\Column\PhpBackend;
use PHPUnit\Framework\Attributes\TestWith;

use function chmod;
use function copy;
use function file_get_contents;
use function file_put_contents;
use function fileperms;
use function is_dir;
use function is_file;
use function json_decode;
use function mkdir;
use function posix_geteuid;
use function scandir;
use function sprintf;
use function substr;
use function unlink;

final class DiskExchangeTest extends FlowIntegrationTestCase
{
    public function test_create_makes_a_private_run_directory_holding_only_the_context(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $directory = substr($exchange->address(), 7);

        static::assertStringStartsWith('file://' . $this->cacheDir->path() . '/flow-run-', $exchange->address());
        static::assertSame('0700', substr(sprintf('%o', fileperms($directory)), -4));
        static::assertSame(['.', '..', 'context'], scandir($directory));
    }

    public function test_create_refuses_a_root_that_is_not_a_directory(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Exchange root must be an existing directory');

        DiskExchange::create($this->cacheDir->suffix('/missing'), new PlainCipher(), Launchers::exchangeContext());
    }

    public function test_publish_claim_complete_and_result_round_trip(): void
    {
        $owner = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $worker = DiskExchange::open($owner->address(), new PlainCipher());
        $directory = substr($owner->address(), 7);

        $owner->publish(new Task('task zero', 0, false));

        static::assertSame('0600', substr(sprintf('%o', fileperms($directory . '/tasks/0')), -4));
        static::assertSame('0700', substr(sprintf('%o', fileperms($directory . '/tasks')), -4));
        static::assertNull($owner->claimedBy(0));
        static::assertNull($owner->result(0));

        $claim = $worker->claim(41);

        static::assertNotNull($claim);
        static::assertSame([0, 'task zero'], [$claim->index, $claim->envelope]);
        static::assertSame(41, $owner->claimedBy(0));
        static::assertSame('41', file_get_contents($directory . '/running/0'));
        static::assertNull($worker->claim(41));

        $worker->complete(0, 'done');

        static::assertSame('done', $owner->result(0));
        static::assertSame(41, $owner->claimedBy(0));
        static::assertTrue(is_file($directory . '/tasks/0'));
        static::assertSame('0600', substr(sprintf('%o', fileperms($directory . '/results/0')), -4));
    }

    public function test_claims_go_lowest_first_and_a_task_is_claimed_once_across_two_workers(): void
    {
        $owner = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $first = DiskExchange::open($owner->address(), new PlainCipher());
        $second = DiskExchange::open($owner->address(), new PlainCipher());
        $owner->publish(new Task('zero', 0, false));
        $owner->publish(new Task('one', 1, false));
        $owner->publish(new Task('two', 2, false));

        static::assertSame(0, $first->claim(1)?->index);
        static::assertSame(1, $second->claim(2)?->index);
        static::assertSame(2, $first->claim(1)?->index);
        static::assertNull($second->claim(2));
    }

    public function test_a_worker_whose_cursor_lags_skips_the_tasks_another_worker_claimed(): void
    {
        $owner = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $first = DiskExchange::open($owner->address(), new PlainCipher());
        $second = DiskExchange::open($owner->address(), new PlainCipher());
        $owner->publish(new Task('zero', 0, false));
        $owner->publish(new Task('one', 1, false));
        $owner->publish(new Task('two', 2, false));
        $first->claim(1);
        $first->claim(1);

        static::assertSame([2, 2], [$second->claim(2)?->index, $owner->claimedBy(2)]);
        static::assertSame([1, 1], [$owner->claimedBy(0), $owner->claimedBy(1)]);
    }

    public function test_a_task_published_after_an_empty_claim_is_claimed_next(): void
    {
        $owner = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $worker = DiskExchange::open($owner->address(), new PlainCipher());
        $owner->publish(new Task('zero', 0, false));
        $worker->claim(1);

        static::assertNull($worker->claim(1));

        $owner->publish(new Task('one', 1, false));

        static::assertSame(1, $worker->claim(1)?->index);
    }

    public function test_a_publish_out_of_index_order_is_refused_and_names_the_next_index(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $exchange->publish(new Task('zero', 0, false));

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Task 2 cannot be published before task 1: an exchange takes tasks in index order from 0, '
        . 'so publish task 1 next');

        $exchange->publish(new Task('two', 2, false));
    }

    public function test_claim_takes_tasks_from_directories_it_cannot_list(): void
    {
        if (posix_geteuid() === 0) {
            static::markTestSkipped('root lists a directory whatever its mode');
        }

        $owner = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $worker = DiskExchange::open($owner->address(), new PlainCipher());
        $directory = substr($owner->address(), 7);
        $owner->publish(new Task('zero', 0, false));
        $owner->publish(new Task('one', 1, false));
        mkdir($directory . '/running', 0700);
        // write and search without read: a name opens, a listing finds nothing
        chmod($directory . '/tasks', 0300);
        chmod($directory . '/running', 0300);

        try {
            $first = $worker->claim(1);
            $second = $worker->claim(1);

            static::assertSame([0, 'zero'], [$first?->index, $first?->envelope]);
            static::assertSame([1, 'one'], [$second?->index, $second?->envelope]);
        } finally {
            chmod($directory . '/tasks', 0700);
            chmod($directory . '/running', 0700);
        }
    }

    public function test_claim_without_a_free_task_returns_null_from_directories_it_cannot_list(): void
    {
        if (posix_geteuid() === 0) {
            static::markTestSkipped('root lists a directory whatever its mode');
        }

        $owner = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $worker = DiskExchange::open($owner->address(), new PlainCipher());
        $directory = substr($owner->address(), 7);
        $owner->publish(new Task('zero', 0, false));
        mkdir($directory . '/running', 0700);
        chmod($directory . '/tasks', 0300);
        chmod($directory . '/running', 0300);

        try {
            static::assertSame(0, $worker->claim(1)?->index);
            static::assertNull($worker->claim(1));
            static::assertNull($worker->claim(1));
        } finally {
            chmod($directory . '/tasks', 0700);
            chmod($directory . '/running', 0700);
        }
    }

    public function test_close_is_visible_to_a_worker_and_closing_twice_is_harmless(): void
    {
        $owner = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $worker = DiskExchange::open($owner->address(), new PlainCipher());

        static::assertFalse($worker->closed());

        $owner->close();
        $owner->close();

        static::assertTrue($worker->closed());
    }

    public function test_a_duplicate_publish_is_refused(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $exchange->publish(new Task('a', 0, false));

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Task 0 was already published');

        $exchange->publish(new Task('b', 0, false));
    }

    public function test_a_completed_task_cannot_be_published_again(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $exchange->publish(new Task('a', 0, false));
        $exchange->claim(1);
        $exchange->complete(0, 'done');

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Task 0 was already published');

        $exchange->publish(new Task('a', 0, false));
    }

    #[TestWith([''])]
    #[TestWith(['/'])]
    #[TestWith(['file:///tmp/other-dir'])]
    #[TestWith(['file:///tmp/flow-run-zz'])]
    public function test_open_refuses_an_address_that_is_not_a_run_directory(string $address): void
    {
        $this->expectException(InvalidArgumentException::class);

        DiskExchange::open($address, new PlainCipher());
    }

    public function test_open_masks_credentials_in_its_refusal(): void
    {
        try {
            DiskExchange::open('http://user:pass@host/flow-run-0123456789abcdef', new PlainCipher());
            static::fail('expected a refusal');
        } catch (InvalidArgumentException $e) {
            static::assertStringNotContainsString('pass', $e->getMessage());
            static::assertStringContainsString('***@', $e->getMessage());
        }
    }

    public function test_open_refuses_a_run_directory_without_its_context(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        unlink(substr($exchange->address(), 7) . '/context');

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Exchange is gone');

        DiskExchange::open($exchange->address(), new PlainCipher());
    }

    public function test_destroy_removes_only_its_own_entries_and_the_four_directories(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $directory = substr($exchange->address(), 7);
        $exchange->publish(new Task('a', 0, false));
        $exchange->publish(new Task('b', 1, false));
        $exchange->claim(1);
        $exchange->complete(0, 'done');
        $exchange->close();

        $exchange->destroy();

        static::assertFalse(is_dir($directory));
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
    }

    public function test_destroy_removes_its_own_entries_from_directories_it_cannot_list(): void
    {
        if (posix_geteuid() === 0) {
            static::markTestSkipped('root lists a directory whatever its mode');
        }

        $owner = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $worker = DiskExchange::open($owner->address(), new PlainCipher());
        $directory = substr($owner->address(), 7);
        $owner->publish(new Task('a', 0, false));
        $owner->publish(new Task('b', 1, false));
        $worker->claim(1);
        $worker->complete(0, 'done');
        $owner->close();

        foreach (['tasks', 'running', 'results'] as $subdirectory) {
            chmod($directory . '/' . $subdirectory, 0300);
        }

        try {
            $owner->destroy();
        } finally {
            foreach (['tasks', 'running', 'results'] as $subdirectory) {
                if (is_dir($directory . '/' . $subdirectory)) {
                    chmod($directory . '/' . $subdirectory, 0700);
                }
            }
        }

        static::assertFalse(is_dir($directory));
    }

    public function test_destroy_removes_the_temp_file_a_killed_worker_left_mid_create(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $directory = substr($exchange->address(), 7);
        $exchange->publish(new Task('a', 0, false));
        $exchange->claim(1);
        file_put_contents($directory . '/running/.0123456789abcdef.1', '7');
        file_put_contents($directory . '/.0123456789abcdef.closed', '');

        $exchange->destroy();

        static::assertFalse(is_dir($directory));
    }

    public function test_destroy_removes_progress_files_and_their_temp_leftovers(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $directory = substr($exchange->address(), 7);
        $exchange->report(42, 'a');
        file_put_contents($directory . '/progress/.0123456789abcdef.43', 'b');

        $exchange->destroy();

        static::assertFalse(is_dir($directory));
    }

    public function test_reports_are_empty_before_any_worker_reported(): void
    {
        static::assertSame(
            [],
            DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext())->reports(),
        );
    }

    public function test_report_replaces_the_previous_report(): void
    {
        $owner = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $worker = DiskExchange::open($owner->address(), new PlainCipher());

        $worker->report(42, 'a');
        $worker->report(42, 'b');
        $worker->report(43, 'c');

        static::assertSame([42 => 'b', 43 => 'c'], $owner->reports());
        static::assertSame('0600', substr(sprintf('%o', fileperms(substr($owner->address(), 7) . '/progress/42')), -4));
    }

    public function test_reports_skips_a_temp_file(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $exchange->report(41, 'a');
        file_put_contents(substr($exchange->address(), 7) . '/progress/.0123456789abcdef.42', 'b');

        static::assertSame([41 => 'a'], $exchange->reports());
    }

    public function test_reports_skips_a_report_that_does_not_decrypt(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, SodiumCipher::generate(), Launchers::exchangeContext());
        $exchange->report(41, 'a');
        file_put_contents(substr($exchange->address(), 7) . '/progress/42', 'torn');

        static::assertSame([41 => 'a'], $exchange->reports());
    }

    public function test_destroy_keeps_a_foreign_file_and_names_it(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $directory = substr($exchange->address(), 7);
        $exchange->publish(new Task('a', 0, false));
        file_put_contents($directory . '/tasks/notes.txt', 'mine');

        try {
            $exchange->destroy();
            static::fail('expected a refusal');
        } catch (RuntimeException $e) {
            static::assertStringContainsString('tasks/notes.txt', $e->getMessage());
        }

        static::assertTrue(is_file($directory . '/tasks/notes.txt'));
        static::assertFalse(is_file($directory . '/tasks/0'));

        unlink($directory . '/tasks/notes.txt');
        $exchange->destroy();

        static::assertFalse(is_dir($directory));
    }

    public function test_destroy_keeps_a_foreign_file_beside_the_subdirectories_and_names_it(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $directory = substr($exchange->address(), 7);
        $exchange->publish(new Task('a', 0, false));
        file_put_contents($directory . '/notes.txt', 'mine');

        try {
            $exchange->destroy();
            static::fail('expected a refusal');
        } catch (RuntimeException $e) {
            static::assertSame(
                'Exchange ' . $directory . ' holds entries it did not create, left in place: notes.txt',
                $e->getMessage(),
            );
        }

        static::assertSame(['.', '..', 'notes.txt'], scandir($directory));
    }

    public function test_destroy_keeps_a_foreign_dot_file_that_is_not_a_create_leftover(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());
        $directory = substr($exchange->address(), 7);
        $exchange->publish(new Task('a', 0, false));
        file_put_contents($directory . '/tasks/.0123456789abcdef.notes', 'mine');

        try {
            $exchange->destroy();
            static::fail('expected a refusal');
        } catch (RuntimeException $e) {
            static::assertStringContainsString('tasks/.0123456789abcdef.notes', $e->getMessage());
        }

        static::assertTrue(is_file($directory . '/tasks/.0123456789abcdef.notes'));

        unlink($directory . '/tasks/.0123456789abcdef.notes');
        $exchange->destroy();
    }

    public function test_a_ciphered_exchange_stores_no_plaintext_and_binds_each_message_to_its_name(): void
    {
        $cipher = SodiumCipher::generate();
        $exchange = DiskExchange::create($this->cacheDir, $cipher, Launchers::exchangeContext());
        $directory = substr($exchange->address(), 7);
        $exchange->publish(new Task('{"secret":"plain"}', 0, false));

        static::assertStringNotContainsString('plain', (string) file_get_contents($directory . '/tasks/0'));
        static::assertNull(json_decode((string) file_get_contents($directory . '/tasks/0'), true));

        $exchange->claim(1);
        $exchange->complete(1, '{"status":0}');
        copy($directory . '/results/1', $directory . '/results/2');

        static::assertSame('{"status":0}', $exchange->result(1));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Exchange message was tampered with or the key differs');

        $exchange->result(2);
    }

    public function test_a_worker_reads_the_context_written_at_create_and_only_ciphered(): void
    {
        $cipher = SodiumCipher::generate();
        $context = new WorkerContext(new PhpBackend(), new IgnoreError())->describe();

        static::assertNotNull($context);

        $owner = DiskExchange::create($this->cacheDir, $cipher, $context);
        $directory = substr($owner->address(), 7);

        static::assertSame(
            $context->normalize(),
            DiskExchange::open($owner->address(), $cipher)->context()->normalize(),
        );
        static::assertSame('0600', substr(sprintf('%o', fileperms($directory . '/context')), -4));
        static::assertStringNotContainsString('PhpBackend', (string) file_get_contents($directory . '/context'));

        $owner->destroy();

        static::assertFalse(is_dir($directory));
    }

    public function test_a_sensitive_context_never_crosses_an_exchange_that_does_not_cipher(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('The launch context holds a secret, the exchange does not cipher it');

        DiskExchange::create(
            $this->cacheDir,
            new PlainCipher(),
            new Description(WorkerContext::class, [], secret: true),
        );
    }

    public function test_a_sensitive_task_never_crosses_an_exchange_that_does_not_cipher(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, new PlainCipher(), Launchers::exchangeContext());

        try {
            $this->expectException(InvalidArgumentException::class);
            $this->expectExceptionMessageIsOrContains('Task 0 holds a secret, the exchange does not cipher it');

            $exchange->publish(new Task('{"secret":"plain"}', 0, true));
        } finally {
            $exchange->destroy();
        }
    }

    public function test_a_sensitive_task_crosses_a_ciphered_exchange(): void
    {
        $exchange = DiskExchange::create($this->cacheDir, SodiumCipher::generate(), Launchers::exchangeContext());
        $exchange->publish(new Task('{"secret":"plain"}', 0, true));

        static::assertSame(0, $exchange->claim(1)?->index);

        $exchange->destroy();
    }
}
