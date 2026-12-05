<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Feature;

use BabelQueue\Queue\Failed\BabelQueueUuidFailedJobProvider;
use BabelQueue\Tests\TestCase;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Queue\Failed\DatabaseFailedJobProvider;
use Illuminate\Queue\Failed\FileFailedJobProvider;
use Illuminate\Queue\Failed\NullFailedJobProvider;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;
use Illuminate\Support\Str;
use RuntimeException;

/**
 * The `database-uuids` failer wrapper, without a broker: a BabelQueue body has no `uuid` key (the envelope is
 * frozen) and still gets a `failed_jobs` row; a standard Laravel payload and every other failer are untouched.
 */
final class BabelQueueUuidFailedJobProviderTest extends TestCase
{
    private const META_ID = '5d0d2f5e-3b6c-4a54-9f0b-0f5a2d7e9c11';

    /** @param \Illuminate\Foundation\Application $app */
    protected function defineEnvironment($app): void
    {
        $app['config']->set('database.default', 'testing');
        $app['config']->set('database.connections.testing', ['driver' => 'sqlite', 'database' => ':memory:', 'prefix' => '']);
        $app['config']->set('queue.failed', ['driver' => 'database-uuids', 'database' => 'testing', 'table' => 'failed_jobs']);
    }

    protected function setUp(): void
    {
        parent::setUp();

        Schema::connection('testing')->create('failed_jobs', function (Blueprint $table): void {
            $table->id();
            $table->string('uuid')->unique();
            $table->text('connection');
            $table->text('queue');
            $table->longText('payload');
            $table->longText('exception');
            $table->timestamp('failed_at')->useCurrent();
        });
    }

    /** @return iterable<string, array{0: string, 1: ?string}> body, expected uuid (null: any fresh uuid) */
    public static function bodies(): iterable
    {
        yield 'versionless body without meta' => ['{"job":"urn:babel:t:a","trace_id":"t","data":{"x":1}}', null];
        yield 'meta without schema_version' => ['{"job":"urn:babel:t:a","trace_id":"t","data":{},"meta":{"id":"' . self::META_ID . '"}}', self::META_ID];
        yield 'schema_version 2' => ['{"job":"urn:babel:t:a","trace_id":"t","data":{},"meta":{"id":"' . self::META_ID . '","schema_version":2}}', self::META_ID];
        yield 'meta.id is not a uuid' => ['{"job":"urn:babel:t:a","trace_id":"t","data":{},"meta":{"id":"msg-1","schema_version":1}}', null];
        yield 'meta.id is not a string' => ['{"job":"urn:babel:t:a","trace_id":"t","data":{},"meta":{"id":7,"schema_version":1}}', null];
        yield 'meta is not an object' => ['{"job":"urn:babel:t:a","trace_id":"t","data":{},"meta":"x"}', null];
        yield 'not json' => ['not-json', null];
        yield 'empty string' => ['', null];
        yield 'top-level list' => ['[1,2]', null];
    }

    #[\PHPUnit\Framework\Attributes\DataProvider('bodies')]
    public function test_a_body_without_a_uuid_key_is_recorded_with_its_bytes_unchanged(string $body, ?string $expected): void
    {
        $failer = $this->app['queue.failer'];
        $this->assertInstanceOf(BabelQueueUuidFailedJobProvider::class, $failer);

        $uuid = $failer->log('babelqueue-redis', 'orders', $body, new RuntimeException('boom'));

        $row = DB::connection('testing')->table('failed_jobs')->first();
        $this->assertNotNull($row);
        $this->assertSame($body, $row->payload);
        $this->assertSame($uuid, $row->uuid);
        $this->assertTrue(Str::isUuid((string) $uuid));
        if ($expected !== null) {
            $this->assertSame($expected, $uuid);
        }
        $this->assertStringContainsString('boom', $row->exception);
        $this->assertSame([(string) $uuid], $failer->ids());
    }

    public function test_a_redelivered_meta_id_gets_a_fresh_uuid_for_the_second_row(): void
    {
        $body = '{"job":"urn:babel:t:a","trace_id":"t","data":{},"meta":{"id":"' . self::META_ID . '","schema_version":1}}';
        $failer = $this->app['queue.failer'];

        $first = $failer->log('c', 'q', $body, new RuntimeException('a'));
        $second = $failer->log('c', 'q', $body, new RuntimeException('b'));

        $this->assertSame(self::META_ID, $first);
        $this->assertNotSame($first, $second);
        $this->assertSame(2, DB::connection('testing')->table('failed_jobs')->count());
    }

    public function test_a_standard_laravel_payload_keeps_the_uuid_it_carries(): void
    {
        $uuid = (string) Str::uuid();
        $payload = (string) json_encode(['uuid' => $uuid, 'displayName' => 'X', 'job' => 'Illuminate\Queue\CallQueuedHandler@call', 'data' => []]);

        $returned = $this->app['queue.failer']->log('redis', 'default', $payload, new RuntimeException('boom'));

        $this->assertSame($uuid, $returned);
        $this->assertSame($payload, DB::connection('testing')->table('failed_jobs')->value('payload'));
    }

    public function test_the_other_failers_are_not_replaced(): void
    {
        foreach ([
            ['driver' => 'database', 'database' => 'testing', 'table' => 'failed_jobs'],
            ['table' => 'failed_jobs', 'database' => 'testing'],
        ] as $config) {
            $this->app['config']->set('queue.failed', $config);
            $this->app->forgetInstance('queue.failer');
            $this->assertInstanceOf(DatabaseFailedJobProvider::class, $this->app['queue.failer']);
        }

        $this->app['config']->set('queue.failed', ['driver' => 'null']);
        $this->app->forgetInstance('queue.failer');
        $this->assertInstanceOf(NullFailedJobProvider::class, $this->app['queue.failer']);

        $this->app['config']->set('queue.failed', ['driver' => 'file', 'path' => sys_get_temp_dir() . '/bq-failed-' . bin2hex(random_bytes(4)) . '.json']);
        $this->app->forgetInstance('queue.failer');
        $this->assertInstanceOf(FileFailedJobProvider::class, $this->app['queue.failer']);
    }

    public function test_a_unique_violation_between_the_check_and_the_insert_still_records_the_row(): void
    {
        $body = '{"job":"urn:babel:t:a","trace_id":"t","data":{},"meta":{"id":"' . self::META_ID . '","schema_version":1}}';
        $raced = false;

        // Another worker records the same meta.id right after this one's existence check.
        DB::connection('testing')->listen(function ($query) use (&$raced): void {
            if (! $raced && str_contains($query->sql, 'select') && str_contains($query->sql, '"uuid"')) {
                $raced = true;
                DB::connection('testing')->table('failed_jobs')->insert([
                    'uuid' => self::META_ID, 'connection' => 'c', 'queue' => 'q', 'payload' => '{}',
                    'exception' => 'other worker', 'failed_at' => now(),
                ]);
            }
        });

        $uuid = $this->app['queue.failer']->log('c', 'q', $body, new RuntimeException('mine'));

        $this->assertTrue($raced);
        $this->assertNotSame(self::META_ID, $uuid);
        $this->assertSame(2, DB::connection('testing')->table('failed_jobs')->count());
        $this->assertSame($body, DB::connection('testing')->table('failed_jobs')->where('uuid', $uuid)->value('payload'));
    }

    public function test_a_foreign_envelope_with_a_stray_uuid_key_does_not_use_it(): void
    {
        $body = '{"job":"urn:babel:t:a","uuid":"not-unique","data":{},"meta":{"id":"' . self::META_ID . '","schema_version":1}}';
        $failer = $this->app['queue.failer'];

        $failer->log('c', 'q', $body, new RuntimeException('a'));
        $second = $failer->log('c', 'q', $body, new RuntimeException('b'));

        $this->assertSame(2, DB::connection('testing')->table('failed_jobs')->count());
        $this->assertNotSame('not-unique', $second);
        $this->assertSame($body, DB::connection('testing')->table('failed_jobs')->orderByDesc('id')->value('payload'));
    }

    public function test_an_application_subclass_of_the_stock_failer_is_left_alone(): void
    {
        $custom = new class ($this->app['db'], 'testing', 'failed_jobs') extends \Illuminate\Queue\Failed\DatabaseUuidFailedJobProvider {
        };
        $this->app->forgetInstance('queue.failer');
        $this->app->singleton('queue.failer', static fn () => $custom);

        $this->assertSame($custom, $this->app['queue.failer']);
    }
}
