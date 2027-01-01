<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Integration;

use BabelQueue\Contracts\ShouldQueuePolyglot;
use BabelQueue\Producer\Publisher;
use BabelQueue\Queue\BabelQueueRedisQueue;
use BabelQueue\Queue\Jobs\BabelQueueJob;
use BabelQueue\Tests\TestCase;
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Bus\Dispatcher;
use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Support\Facades\DB;
use PHPUnit\Framework\Attributes\DataProvider;

/**
 * The Redis driver against a real Redis (predis). Skipped unless
 * BABELQUEUE_TEST_REDIS is set; the CI coverage job provides a redis service.
 * Covers the produce + reserve/ack round-trip that the parent RedisQueue's Lua
 * reservation makes impractical to mock.
 */
final class BabelQueueRedisQueueTest extends TestCase
{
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
        $app['config']->set('queue.connections.bqredis', [
            'driver' => 'babelqueue-redis',
            'connection' => 'bqtest',
            'queue' => 'bqtest_' . bin2hex(random_bytes(4)),
            'retry_after' => 90,
            'block_for' => null,
        ]);
        $app['config']->set('queue.connections.bqredis_after_commit', [
            'driver' => 'babelqueue-redis',
            'connection' => 'bqtest',
            'queue' => 'bqtest_' . bin2hex(random_bytes(4)),
            'retry_after' => 90,
            'block_for' => null,
            'after_commit' => true,
        ]);
        $app['config']->set('database.default', 'bqsqlite');
        $app['config']->set('database.connections.bqsqlite', ['driver' => 'sqlite', 'database' => ':memory:']);
    }

    private function queue(): QueueContract
    {
        if (! getenv('BABELQUEUE_TEST_REDIS')) {
            $this->markTestSkipped('Set BABELQUEUE_TEST_REDIS to run the Redis driver integration test.');
        }

        return $this->app['queue']->connection('bqredis');
    }

    public function test_push_polyglot_then_pop_round_trips_the_canonical_envelope(): void
    {
        $queue = $this->queue();
        $this->assertInstanceOf(BabelQueueRedisQueue::class, $queue);

        $id = $queue->push(new RedisOrderJob());
        $this->assertNotSame('', $id);
        $this->assertSame(1, $queue->size());

        $job = $queue->pop();
        $this->assertInstanceOf(BabelQueueJob::class, $job);

        $env = json_decode($job->getRawBody(), true);
        $this->assertSame('urn:babel:orders:created', $env['job']);
        $this->assertSame($id, $env['meta']['id']);
        $this->assertSame(['order_id' => 7], $env['data']);
        $this->assertSame($id, $job->getJobId()); // prefers the polyglot meta.id

        $job->delete();
    }

    public function test_pop_returns_null_on_an_empty_queue(): void
    {
        $this->assertNull($this->queue()->pop());
    }

    public function test_push_of_a_standard_job_uses_the_parent_redis_queue(): void
    {
        $queue = $this->queue();
        $queue->push(new RedisPlainJob()); // not polyglot → parent RedisQueue::push

        $this->assertSame(1, $queue->size());
    }

    /** @return iterable<string, array{0: string}> every public way to push a job with a delay */
    public static function delayedRoutes(): iterable
    {
        foreach (['later', 'laterOn', 'bulk with a delay', 'dispatch()->delay()', 'Publisher::later'] as $route) {
            yield $route => [$route];
        }
    }

    #[DataProvider('delayedRoutes')]
    public function test_a_delayed_polyglot_job_is_stored_as_the_canonical_envelope(string $route): void
    {
        $queue = $this->queue();
        $name = (string) config('queue.connections.bqredis.queue');
        $before = time();

        match ($route) {
            'later' => $queue->later(60, new RedisOrderJob()),
            'laterOn' => $queue->laterOn($name, 60, new RedisOrderJob()),
            'bulk with a delay' => $queue->bulk([(new RedisDelayedOrderJob())->delay(60)]),
            'dispatch()->delay()' => $this->app->make(Dispatcher::class)
                ->dispatch((new RedisDelayedOrderJob())->onConnection('bqredis')->delay(60)),
            'Publisher::later' => (new Publisher($this->app['queue'], 'bqredis'))
                ->later(60, 'urn:babel:orders:created', ['order_id' => 7]),
        };

        $delayed = $this->delayedMembers($name);
        $this->assertCount(1, $delayed);
        $this->assertSame(0, $this->readyLength($name));

        $body = (string) array_key_first($delayed);
        $env = json_decode($body, true);
        $this->assertSame(['job', 'trace_id', 'data', 'meta', 'attempts'], array_keys($env), $body);
        $this->assertSame('urn:babel:orders:created', $env['job']);
        $this->assertSame(['order_id' => 7], $env['data']);
        $this->assertSame($name, $env['meta']['queue']);
        $this->assertSame(0, $env['attempts']);
        $this->assertGreaterThanOrEqual($before + 60, (int) current($delayed));
        $this->assertLessThanOrEqual(time() + 61, (int) current($delayed));
    }

    public function test_bulk_without_a_delay_stores_envelopes_on_the_ready_list(): void
    {
        $queue = $this->queue();
        $queue->bulk([new RedisOrderJob(), new RedisOrderJob()]);

        $name = (string) config('queue.connections.bqredis.queue');
        $bodies = $this->app['redis']->connection('bqtest')->lrange('queues:' . $name, 0, -1);
        $this->assertCount(2, $bodies);

        foreach ($bodies as $body) {
            $this->assertSame('urn:babel:orders:created', json_decode($body, true)['job'], $body);
        }
    }

    public function test_later_returns_the_message_id(): void
    {
        $queue = $this->queue();
        $id = $queue->later(60, new RedisOrderJob());

        $env = json_decode((string) array_key_first($this->delayedMembers((string) config('queue.connections.bqredis.queue'))), true);
        $this->assertSame($env['meta']['id'], $id);
    }

    public function test_a_delayed_polyglot_job_still_waits_for_the_transaction_to_commit(): void
    {
        $this->queue();
        $queue = $this->app['queue']->connection('bqredis_after_commit');
        $name = (string) config('queue.connections.bqredis_after_commit.queue');

        $id = DB::transaction(function () use ($queue, $name): mixed {
            $id = $queue->later(60, new RedisOrderJob());
            $this->assertCount(0, $this->delayedMembers($name));

            return $id;
        });

        $this->assertCount(1, $this->delayedMembers($name));
        $this->assertSame(json_decode((string) array_key_first($this->delayedMembers($name)), true)['meta']['id'], $id);
    }

    public function test_a_pushed_polyglot_job_waits_for_the_transaction_to_commit(): void
    {
        $this->queue();
        $queue = $this->app['queue']->connection('bqredis_after_commit');
        $name = (string) config('queue.connections.bqredis_after_commit.queue');

        $id = DB::transaction(function () use ($queue, $name): mixed {
            $id = $queue->push(new RedisOrderJob());
            $this->assertSame(0, $this->readyLength($name));

            return $id;
        });

        $this->assertSame(1, $this->readyLength($name));
        $body = (string) $this->app['redis']->connection('bqtest')->lindex('queues:' . $name, 0);
        $this->assertSame(json_decode($body, true)['meta']['id'], $id);
    }

    public function test_a_rolled_back_transaction_writes_nothing_to_redis(): void
    {
        $this->queue();
        $queue = $this->app['queue']->connection('bqredis_after_commit');
        $name = (string) config('queue.connections.bqredis_after_commit.queue');

        DB::beginTransaction();
        $queue->push(new RedisOrderJob());
        $queue->later(60, new RedisOrderJob());
        DB::rollBack();

        $this->assertSame(0, $this->readyLength($name));
        $this->assertCount(0, $this->delayedMembers($name));
    }

    /** @return array<string, mixed> delayed body => score */
    private function delayedMembers(string $queue): array
    {
        return $this->app['redis']->connection('bqtest')->zrange('queues:' . $queue . ':delayed', 0, -1, ['withscores' => true]);
    }

    private function readyLength(string $queue): int
    {
        return (int) $this->app['redis']->connection('bqtest')->llen('queues:' . $queue);
    }
}

final class RedisDelayedOrderJob implements ShouldQueuePolyglot
{
    use Queueable;

    public function getBabelUrn(): string
    {
        return 'urn:babel:orders:created';
    }

    /** @return array<string, mixed> */
    public function toPayload(): array
    {
        return ['order_id' => 7];
    }
}

final class RedisPlainJob
{
    public function handle(): void
    {
    }
}

final class RedisOrderJob implements ShouldQueuePolyglot
{
    public function getBabelUrn(): string
    {
        return 'urn:babel:orders:created';
    }

    /** @return array<string, mixed> */
    public function toPayload(): array
    {
        return ['order_id' => 7];
    }
}
