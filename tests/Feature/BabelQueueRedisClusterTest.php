<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Feature;

use BabelQueue\Contracts\ShouldQueuePolyglot;
use BabelQueue\Queue\BabelQueueRedisQueue;
use BabelQueue\Tests\TestCase;
use Illuminate\Contracts\Redis\Factory as RedisFactory;
use Illuminate\Queue\RedisQueue;
use Illuminate\Redis\Connections\PhpRedisClusterConnection;
use Mockery;

/**
 * {@see BabelQueueRedisQueue} on a (mocked) phpredis cluster connection. Laravel 13 added hash tagging and a
 * separate bulk path there; both would break the polyglot wire on the stock implementation.
 */
final class BabelQueueRedisClusterTest extends TestCase
{
    /** Skip when the installed Laravel lacks the RedisQueue method the override under test replaces. */
    private function requireRedisQueueMethod(string $method): void
    {
        if (! method_exists(RedisQueue::class, $method)) {
            $this->markTestSkipped("This Laravel version has no RedisQueue::{$method}().");
        }
    }

    /** @param list<array{keys: list<string>, payloads: list<string>}> $pushed filled with every script call */
    private function queue(array &$pushed): BabelQueueRedisQueue
    {
        $connection = Mockery::mock(PhpRedisClusterConnection::class);
        $connection->shouldReceive('isCluster')->andReturn(true);
        // phpredis `eval($script, $arguments, $numKeys)`, as the connection wrapper passes it on.
        $connection->shouldReceive('command')->with('eval', Mockery::type('array'))->andReturnUsing(
            function (string $method, array $parameters) use (&$pushed): void {
                [, $arguments, $numKeys] = $parameters;
                $pushed[] = [
                    'keys' => array_values(array_slice($arguments, 0, $numKeys)),
                    'payloads' => array_values(array_slice($arguments, $numKeys)),
                ];
            },
        );
        $factory = Mockery::mock(RedisFactory::class);
        $factory->shouldReceive('connection')->andReturn($connection);

        $queue = new BabelQueueRedisQueue($factory, 'orders', null, 60, null);
        $queue->setContainer($this->app);
        $queue->setConnectionName('babelqueue-redis');

        return $queue;
    }

    public function test_an_untagged_queue_name_gets_no_hash_tag(): void
    {
        $this->requireRedisQueueMethod('getQueueRedisKey');

        $pushed = [];
        $this->queue($pushed)->push(new ClusterOrderJob());

        $this->assertSame(['queues:orders', 'queues:orders:notify'], $pushed[0]['keys']);
    }

    public function test_bulk_publishes_polyglot_jobs_as_envelopes(): void
    {
        $this->requireRedisQueueMethod('bulkOnClusterConnection');

        $pushed = [];
        $this->queue($pushed)->bulk([new ClusterOrderJob(), new ClusterOrderJob()]);

        $this->assertCount(2, $pushed);

        foreach ($pushed as $call) {
            $this->assertSame(['queues:orders', 'queues:orders:notify'], $call['keys']);
            $this->assertSame('urn:babel:orders:created', json_decode($call['payloads'][0], true)['job']);
        }
    }

    public function test_bulk_publishes_a_delayed_polyglot_job_as_an_envelope(): void
    {
        $this->requireRedisQueueMethod('bulkOnClusterConnection');

        $job = new ClusterOrderJob();
        $job->delay = 30;
        $pushed = [];
        $this->queue($pushed)->bulk([$job]);

        $this->assertCount(1, $pushed);
        $this->assertSame(['queues:orders:delayed'], $pushed[0]['keys']);
        // Script arguments after the key: the score, then the body.
        $this->assertSame('urn:babel:orders:created', json_decode($pushed[0]['payloads'][1], true)['job']);
    }

    public function test_bulk_of_standard_jobs_keeps_laravels_own_path(): void
    {
        $this->requireRedisQueueMethod('bulkOnClusterConnection');

        $pushed = [];
        $this->queue($pushed)->bulk([new ClusterPlainJob(), new ClusterPlainJob()]);

        // Stock Laravel sends both payloads in one script call.
        $this->assertCount(1, $pushed);
        $this->assertCount(2, $pushed[0]['payloads']);
    }
}

final class ClusterOrderJob implements ShouldQueuePolyglot
{
    public ?int $delay = null;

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

final class ClusterPlainJob
{
    public function handle(): void
    {
    }
}
