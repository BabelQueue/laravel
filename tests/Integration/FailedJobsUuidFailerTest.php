<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Integration;

use BabelQueue\Queue\Failed\BabelQueueUuidFailedJobProvider;
use BabelQueue\Tests\TestCase;
use Illuminate\Contracts\Redis\Factory as RedisFactory;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Queue\Console\WorkCommand;
use Illuminate\Queue\Failed\DatabaseFailedJobProvider;
use Illuminate\Queue\Failed\DatabaseUuidFailedJobProvider;
use Illuminate\Redis\Connections\Connection;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;
use Illuminate\Support\Str;
use RuntimeException;

/**
 * QA S14: with the DLQ disabled and Laravel 11/12's default `database-uuids` failer, a failed BabelQueue message
 * (a versionless body, a `schema_version: 2` body, a valid job whose handler throws) must land in `failed_jobs`.
 * Laravel's provider reads `json_decode($payload, true)['uuid']`, which a frozen-envelope body never has; the
 * message used to be deleted and the failer to raise `Undefined array key "uuid"`.
 *
 * Runs the real `queue:work` command against a real Redis (skipped unless BABELQUEUE_TEST_REDIS is set) and the
 * `queue:retry` round trip. The stock `database` failer must keep working.
 */
final class FailedJobsUuidFailerTest extends TestCase
{
    private const META_ID = '0b6f6b1c-0d0e-4f64-8a55-3c3a1f0f7a11';

    private const NO_META = '{"job":"urn:babel:t:ok","trace_id":"t-nometa","data":{"x":1}}';

    private const SV2 = '{"job":"urn:babel:t:ok","trace_id":"t-sv2","data":{"x":1},"meta":{"id":"0b6f6b1c-0d0e-4f64-8a55-3c3a1f0f7a11","schema_version":2}}';

    private const THROWING = '{"job":"urn:babel:t:boom","trace_id":"t-boom","data":{"x":1},"meta":{"id":"0b6f6b1c-0d0e-4f64-8a55-3c3a1f0f7a11","schema_version":1}}';

    private string $queueName = '';

    private string $failerDriver = 'database-uuids';

    /** @param \Illuminate\Foundation\Application $app */
    protected function defineEnvironment($app): void
    {
        $url = getenv('BABELQUEUE_TEST_REDIS') ?: 'redis://127.0.0.1:6379';
        $parts = parse_url($url) ?: [];

        $app['config']->set('database.redis.client', 'predis');
        $app['config']->set('database.redis.bqtest', [
            'host' => $parts['host'] ?? '127.0.0.1',
            'port' => $parts['port'] ?? 6379,
            'database' => isset($parts['path']) ? (int) ltrim((string) $parts['path'], '/') : 0,
        ]);
        $app['config']->set('database.default', 'testing');
        $app['config']->set('database.connections.testing', ['driver' => 'sqlite', 'database' => ':memory:', 'prefix' => '']);
        $app['config']->set('babelqueue.dead_letter.enabled', false);
        $app['config']->set('babelqueue.handlers', ['urn:babel:t:boom' => ThrowingHandler::class]);
    }

    protected function setUp(): void
    {
        parent::setUp();

        // `queue:work` registers its JobFailed listener once per process; each test builds a new application.
        WorkCommand::flushState();
    }

    protected function tearDown(): void
    {
        WorkCommand::flushState();

        if ($this->queueName !== '') {
            $this->command("for i = 1, #KEYS do redis.call('del', KEYS[i]) end return 1", $this->keys());
        }

        parent::tearDown();
    }

    private function prepare(string $driver): void
    {
        if (! getenv('BABELQUEUE_TEST_REDIS')) {
            $this->markTestSkipped('Set BABELQUEUE_TEST_REDIS to run the failed_jobs failer integration test.');
        }

        $this->failerDriver = $driver;
        $this->queueName = 'bqfail_' . bin2hex(random_bytes(4));
        $this->app['config']->set('queue.default', 'babelqueue-redis');
        $this->app['config']->set('queue.connections.babelqueue-redis', [
            'driver' => 'babelqueue-redis',
            'connection' => 'bqtest',
            'queue' => $this->queueName,
            'retry_after' => 90,
        ]);
        $this->app['config']->set('queue.failed', ['driver' => $driver, 'database' => 'testing', 'table' => 'failed_jobs']);
        $this->app->forgetInstance('queue.failer');

        Schema::connection('testing')->create('failed_jobs', function (Blueprint $table) use ($driver): void {
            $table->id();
            if ($driver === 'database-uuids') {
                $table->string('uuid')->unique();
            }
            $table->text('connection');
            $table->text('queue');
            $table->longText('payload');
            $table->longText('exception');
            $table->timestamp('failed_at')->useCurrent();
        });
    }

    /** @return list<string> */
    private function keys(): array
    {
        $base = 'queues:' . $this->queueName;

        return [$base, $base . ':delayed', $base . ':reserved', $base . ':notify', $base . '.dlq', $base . '.dlq:notify'];
    }

    /**
     * @param  list<string>  $keys
     * @param  list<string|int>  $args
     */
    private function command(string $lua, array $keys, array $args = []): mixed
    {
        /** @var Connection $connection */
        $connection = $this->app->make(RedisFactory::class)->connection('bqtest');

        return $connection->eval($lua, count($keys), ...$keys, ...$args);
    }

    private function push(string $body): void
    {
        $this->command("return redis.call('rpush', KEYS[1], ARGV[1])", ['queues:' . $this->queueName], [$body]);
    }

    private function work(): void
    {
        $this->artisan('queue:work', [
            'connection' => 'babelqueue-redis',
            '--queue' => $this->queueName,
            '--tries' => 1,
            '--stop-when-empty' => true,
            '--sleep' => 0,
        ])->run();
    }

    /** @return iterable<string, array{0: string}> */
    public static function failingBodies(): iterable
    {
        yield 'versionless body (no meta)' => [self::NO_META];
        yield 'schema_version 2 body' => [self::SV2];
        yield 'valid job whose handler throws' => [self::THROWING];
        yield 'not json' => ['not-json'];
    }

    #[\PHPUnit\Framework\Attributes\DataProvider('failingBodies')]
    public function test_a_failed_message_is_recorded_in_failed_jobs_with_the_original_body(string $body): void
    {
        $this->prepare('database-uuids');
        $this->assertInstanceOf(BabelQueueUuidFailedJobProvider::class, $this->app['queue.failer']);

        $this->push($body);
        $this->work();

        $rows = DB::connection('testing')->table('failed_jobs')->get();
        $this->assertCount(1, $rows, 'the failed message must not be lost');
        $this->assertSame($body, $rows[0]->payload, 'the stored payload is the original body, nothing is added');
        $this->assertTrue(Str::isUuid($rows[0]->uuid));
        $this->assertSame($this->queueName, $rows[0]->queue);

        $base = 'queues:' . $this->queueName;
        foreach ([$base, $base . ':reserved', $base . ':delayed'] as $key) {
            $this->assertSame(0, (int) $this->command('return redis.call("exists", KEYS[1])', [$key]), $key);
        }
    }

    public function test_the_row_uuid_is_meta_id_when_it_is_a_valid_uuid_and_unused_else_a_fresh_uuid(): void
    {
        $this->prepare('database-uuids');

        $this->push(self::THROWING);
        $this->push(self::THROWING); // the same meta.id redelivered, failing again
        $this->push(self::NO_META);
        $this->work();

        $uuids = DB::connection('testing')->table('failed_jobs')->orderBy('id')->pluck('uuid')->all();
        $this->assertCount(3, $uuids);
        $this->assertSame(self::META_ID, $uuids[0]);
        $this->assertNotSame(self::META_ID, $uuids[1], 'a second row never reuses an existing uuid');
        $this->assertCount(3, array_unique($uuids));
        $this->assertContainsOnly('string', $uuids);
        foreach ($uuids as $uuid) {
            $this->assertTrue(Str::isUuid($uuid));
        }
    }

    public function test_queue_retry_pushes_the_envelope_back_without_a_uuid_key(): void
    {
        $this->prepare('database-uuids');

        $this->push(self::THROWING);
        $this->work();
        $uuid = (string) DB::connection('testing')->table('failed_jobs')->value('uuid');
        $this->assertSame(self::META_ID, $uuid);

        $this->artisan('queue:retry', ['id' => [$uuid]])->assertSuccessful();

        $this->assertSame(0, DB::connection('testing')->table('failed_jobs')->count(), 'queue:retry forgets the row');
        $back = $this->command('return redis.call("lrange", KEYS[1], 0, -1)', ['queues:' . $this->queueName]);
        $this->assertIsArray($back);
        $this->assertCount(1, $back);

        $this->assertSame(self::THROWING, (string) $back[0], 'the same bytes');
        $this->assertArrayNotHasKey('uuid', json_decode((string) $back[0], true), 'no uuid reaches the wire');
    }

    public function test_queue_retry_puts_a_babelqueue_body_back_byte_for_byte_except_attempts(): void
    {
        $this->prepare('database-uuids');

        // Empty objects (top level and nested), an empty list, escapes, a float spelling and a key order that a
        // json_decode/json_encode round trip would change; `attempts` is the only thing retry may touch.
        $body = '{"job":"urn:babel:t:boom","trace_id":"t","data":{},"x":{"opts":{},"list":[],"f":1.0,"s":"\u00e9\/\u00fc"},'
            . '"attempts":3,"meta":{"id":"' . self::META_ID . '","schema_version":1}}';
        $expected = str_replace('"attempts":3', '"attempts":0', $body);

        $this->app['queue.failer']->log('babelqueue-redis', $this->queueName, $body, new RuntimeException('boom'));
        $this->assertSame($body, DB::connection('testing')->table('failed_jobs')->value('payload'));

        $this->artisan('queue:retry', ['id' => ['all']])->assertSuccessful();

        $back = $this->command('return redis.call("lrange", KEYS[1], 0, -1)', ['queues:' . $this->queueName]);
        $this->assertSame([$expected], $back);
        $this->assertSame(0, DB::connection('testing')->table('failed_jobs')->count());
    }

    public function test_queue_retry_puts_a_non_json_poison_body_back_untouched(): void
    {
        $this->prepare('database-uuids');

        $this->app['queue.failer']->log('babelqueue-redis', $this->queueName, 'not-json', new RuntimeException('boom'));
        $this->artisan('queue:retry', ['id' => ['all']])->assertSuccessful();

        $this->assertSame(['not-json'], $this->command('return redis.call("lrange", KEYS[1], 0, -1)', ['queues:' . $this->queueName]));
    }

    public function test_queue_retry_of_a_standard_laravel_job_keeps_the_stock_behaviour(): void
    {
        $this->prepare('database-uuids');
        $this->app['config']->set('queue.connections.laravel-redis', [
            'driver' => 'redis',
            'connection' => 'bqtest',
            'queue' => $this->queueName,
            'retry_after' => 90,
        ]);

        $uuid = (string) Str::uuid();
        $payload = (string) json_encode([
            'uuid' => $uuid,
            'displayName' => 'App\\Jobs\\X',
            'job' => 'Illuminate\\Queue\\CallQueuedHandler@call',
            'maxTries' => null,
            'data' => ['commandName' => 'App\\Jobs\\X'],
            'attempts' => 2,
        ]);
        $this->app['queue.failer']->log('laravel-redis', $this->queueName, $payload, new RuntimeException('boom'));

        $this->artisan('queue:retry', ['id' => [$uuid]])->assertSuccessful();

        $back = $this->command('return redis.call("lrange", KEYS[1], 0, -1)', ['queues:' . $this->queueName]);
        $this->assertIsArray($back);
        $this->assertCount(1, $back);
        // The stock command: attempts reset and the payload re-encoded (json_encode escapes the slashes).
        $decoded = json_decode($payload, true);
        $decoded['attempts'] = 0;
        $this->assertSame(json_encode($decoded), $back[0]);
        $this->assertSame(0, DB::connection('testing')->table('failed_jobs')->count());
    }

    public function test_a_standard_laravel_payload_keeps_its_own_uuid(): void
    {
        $this->prepare('database-uuids');

        $uuid = (string) Str::uuid();
        $payload = json_encode(['uuid' => $uuid, 'displayName' => 'X', 'job' => 'Illuminate\Queue\CallQueuedHandler@call', 'data' => []]);

        $returned = $this->app['queue.failer']->log('redis', 'default', (string) $payload, new RuntimeException('boom'));

        $this->assertSame($uuid, $returned);
        $this->assertSame($uuid, DB::connection('testing')->table('failed_jobs')->value('uuid'));
    }

    public function test_the_stock_database_failer_is_not_replaced_and_still_records_the_message(): void
    {
        $this->prepare('database');
        $failer = $this->app['queue.failer'];
        $this->assertInstanceOf(DatabaseFailedJobProvider::class, $failer);
        $this->assertNotInstanceOf(DatabaseUuidFailedJobProvider::class, $failer);

        $this->push(self::NO_META);
        $this->work();

        $this->assertSame(1, DB::connection('testing')->table('failed_jobs')->count());
    }
}
