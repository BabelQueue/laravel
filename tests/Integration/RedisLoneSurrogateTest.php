<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Integration;

use BabelQueue\Queue\BabelQueueRedisQueue;
use BabelQueue\Queue\Jobs\BabelQueueJob;
use BabelQueue\Tests\TestCase;
use PHPUnit\Framework\Attributes\DataProvider;

/**
 * ADR-0045 (X-30) on the Redis consumer: a body with a lone surrogate escape in any string is poison once it has been
 * through the real reserve script (cjson), whatever the script does with it, and a valid pair never is. Runs against a
 * real Redis and is skipped unless BABELQUEUE_TEST_REDIS is set.
 */
final class RedisLoneSurrogateTest extends TestCase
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
            'queue' => 'bqsurrogate_' . bin2hex(random_bytes(4)),
            'retry_after' => 90,
            'block_for' => null,
        ]);
    }

    /**
     * @return array<string, array{0: string, 1: bool}> body, whether it is poison
     */
    public static function bodies(): array
    {
        $env = static fn (string $data): string => '{"job":"urn:babel:orders:created","trace_id":"t","data":' . $data . ',"meta":{"id":"m1","queue":"orders","lang":"php","schema_version":1,"created_at":1},"attempts":0}';

        return [
            'lone high in a data value' => [$env('{"a":"\ud800"}'), true],
            'lone low in a data value' => [$env('{"a":"\udc00"}'), true],
            'high followed by a non-low escape' => [$env('{"a":"\ud800A"}'), true],
            'lone surrogate in a member name' => [$env('{"\ud800":1}'), true],
            'lone surrogate after a valid pair' => [$env('{"a":"😀\ud800"}'), true],
            'a valid pair' => [$env('{"a":"😀"}'), false],
            'the boundary code units' => [$env('{"a":"퟿"}'), false],
            'an escaped backslash' => [$env('{"a":"\\\\ud800"}'), false],
        ];
    }

    #[DataProvider('bodies')]
    public function test_the_reserved_job_agrees_with_the_adr_0045_verdict(string $body, bool $poison): void
    {
        if (! getenv('BABELQUEUE_TEST_REDIS')) {
            $this->markTestSkipped('Set BABELQUEUE_TEST_REDIS to run the Redis lone-surrogate integration test.');
        }

        $queue = $this->app['queue']->connection('bqredis');
        $this->assertInstanceOf(BabelQueueRedisQueue::class, $queue);

        $queue->pushRaw($body);
        $job = $queue->pop();

        $this->assertInstanceOf(BabelQueueJob::class, $job);
        $this->assertSame($poison, $job->isPoison(), $poison ? 'must be poison' : 'must not be poison');

        $job->delete();
    }
}
