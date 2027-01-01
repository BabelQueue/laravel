<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Feature;

use BabelQueue\Contracts\PolyglotMessage;
use BabelQueue\Exceptions\InvalidEnvelopeException;
use BabelQueue\Queue\BabelQueueArtemisQueue;
use BabelQueue\Queue\BabelQueueRabbitQueue;
use BabelQueue\Queue\BabelQueueRedisQueue;
use BabelQueue\Support\AttemptCounter;
use BabelQueue\Tests\TestCase;
use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Contracts\Redis\Factory as RedisFactory;
use Illuminate\Queue\Connectors\ConnectorInterface;
use Illuminate\Queue\Events\JobFailed;
use Illuminate\Queue\MaxAttemptsExceededException;
use Illuminate\Queue\Worker;
use Illuminate\Queue\WorkerOptions;
use Illuminate\Support\Facades\Exceptions;
use Mockery;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;
use PHPUnit\Framework\Attributes\DataProvider;
use RuntimeException;
use Stomp\StatefulStomp;
use Stomp\Transport\Frame;
use Stomp\Transport\Message;

/**
 * An attempts counter at or beyond the integer limit, under Laravel's own {@see Worker}: nothing raises a
 * `TypeError` or a cast warning, a bounded worker fails the message and it leaves the queue.
 *
 * RabbitMQ and Artemis are in-memory fakes. The Redis cases need a real Redis and are skipped unless
 * BABELQUEUE_TEST_REDIS is set.
 */
final class AttemptsOverflowTest extends TestCase
{
    private const BEYOND = '99999999999999999999';

    /** @var list<string> the bodies written to the dead-letter queue */
    private array $deadLetters = [];

    private int $failedEvents = 0;

    /** @var list<string> the bodies still queued on the fake broker */
    private array $ready = [];

    /** @var list<array<string, mixed>> the headers of each message put back on the fake broker */
    private array $republished = [];

    private int $unacked = 0;

    private string $redisQueueName = '';

    /** @param \Illuminate\Foundation\Application $app */
    protected function defineEnvironment($app): void
    {
        $parts = parse_url(getenv('BABELQUEUE_TEST_REDIS') ?: 'redis://127.0.0.1:6379') ?: [];

        $app['config']->set('database.redis.client', 'predis');
        $app['config']->set('database.redis.bqtest', [
            'host' => $parts['host'] ?? '127.0.0.1',
            'port' => $parts['port'] ?? 6379,
            'database' => isset($parts['path']) ? (int) ltrim((string) $parts['path'], '/') : 0,
        ]);
    }

    protected function setUp(): void
    {
        parent::setUp();

        OverflowOrderHandler::$attempts = [];

        config([
            'babelqueue.handlers' => ['urn:babel:orders:created' => OverflowOrderHandler::class],
            'babelqueue.dead_letter' => ['enabled' => true],
        ]);

        Exceptions::fake();

        $this->app['events']->listen(JobFailed::class, function (): void {
            $this->failedEvents++;
        });
    }

    protected function tearDown(): void
    {
        if ($this->redisQueueName !== '') {
            $base = 'queues:' . $this->redisQueueName;
            $this->redis()->del([$base, $base . ':delayed', $base . ':reserved', $base . ':notify', $base . '.dlq', $base . '.dlq:notify']);
        }

        parent::tearDown();
    }

    /**
     * @return array<string, array{mixed, int}>
     */
    public static function counters(): array
    {
        $max = PHP_INT_MAX - 1;

        return [
            'zero' => [0, 0],
            'an ordinary count' => [7, 7],
            'a numeric string' => ['7', 7],
            'below the cap' => [PHP_INT_MAX - 2, PHP_INT_MAX - 2],
            'the integer limit' => [PHP_INT_MAX, $max],
            'a string past the limit' => [self::BEYOND, $max],
            'a float past the limit' => [9.2233720368548e18, $max],
            'a huge float' => [1e100, $max],
            'a huge numeric string' => ['1e1000', $max],
            'infinity' => [INF, $max],
            'minus infinity' => [-INF, 0],
            'not a number' => [NAN, 0],
            'negative' => [-5, 0],
            'a huge negative numeric string' => ['-1e100', 0],
            'a fraction' => [2.5, 2],
            'not numeric' => ['abc', 0],
            'absent' => [null, 0],
        ];
    }

    #[DataProvider('counters')]
    public function test_a_wire_counter_is_read_as_a_bounded_integer(mixed $value, int $expected): void
    {
        $this->assertSame($expected, AttemptCounter::prior($value));
    }

    /**
     * @return array<string, array{string, string, array<string, mixed>}> driver, body `attempts` literal, headers
     */
    public static function brokerCounters(): array
    {
        $literals = [
            'the integer limit' => (string) PHP_INT_MAX,
            'one past the limit' => '9223372036854775808',
            'a huge number' => '1e100',
            'an infinite number' => '1e400',
        ];

        $cases = [];

        foreach (['rabbitmq' => 'x-attempts', 'artemis' => 'bq_attempts'] as $driver => $header) {
            foreach ($literals as $name => $literal) {
                $cases["$driver, body $name"] = [$driver, $literal, []];
            }

            $cases["$driver, body string past the limit"] = [$driver, '"' . self::BEYOND . '"', []];
            $cases["$driver, header at the limit"] = [$driver, '0', [$header => (string) PHP_INT_MAX]];
            $cases["$driver, header past the limit"] = [$driver, '0', [$header => self::BEYOND]];
            $cases["$driver, header huge numeric string"] = [$driver, '0', [$header => '1e1000']];
        }

        $cases['rabbitmq, integer header at the limit'] = ['rabbitmq', '0', ['x-attempts' => PHP_INT_MAX]];

        return $cases;
    }

    /**
     * @param  array<string, mixed>  $headers
     */
    #[DataProvider('brokerCounters')]
    public function test_a_bounded_worker_fails_the_message_and_removes_it(string $driver, string $attempts, array $headers): void
    {
        $this->connect($this->brokerQueue($driver, self::body($attempts), $headers));

        for ($i = 0; $i < 3 && ($this->ready !== [] || $this->unacked > 0); $i++) {
            $this->work(1);
        }

        $this->assertSame([], $this->ready);
        $this->assertSame(0, $this->unacked, 'the delivery is acknowledged');
        $this->assertFailedOnce();
    }

    /**
     * With unlimited tries the message is released: what goes back to the broker is still readable.
     */
    #[DataProvider('brokerCounters')]
    public function test_an_unbounded_worker_releases_the_message_without_overflowing(string $driver, string $attempts, array $headers): void
    {
        $this->connect($this->brokerQueue($driver, self::body($attempts), $headers));

        $this->work(0);
        $this->work(0);

        $this->assertSame([PHP_INT_MAX, PHP_INT_MAX], OverflowOrderHandler::$attempts);
        $this->assertSame(0, $this->failedEvents);
        $header = $driver === 'rabbitmq' ? 'x-attempts' : 'bq_attempts';
        $this->assertSame([(string) PHP_INT_MAX, (string) PHP_INT_MAX], array_map(strval(...), array_column($this->republished, $header)));
        Exceptions::assertNotReported(\TypeError::class);
        Exceptions::assertNotReported(\ErrorException::class);
    }

    /**
     * @return array<string, array{string, string}> where the element waits, body `attempts` literal
     */
    public static function redisCounters(): array
    {
        $cases = [];

        foreach (['list', 'zset'] as $store) {
            foreach ([
                'the integer limit' => (string) PHP_INT_MAX,
                'one past the limit' => '9223372036854775808',
                'the float the reserve script writes' => '9.2233720368548e+18',
                'a huge number' => '1e100',
            ] as $name => $literal) {
                $cases["$store, $name"] = [$store, $literal];
            }
        }

        return $cases;
    }

    #[DataProvider('redisCounters')]
    public function test_a_bounded_redis_worker_fails_the_message_and_removes_it(string $store, string $attempts): void
    {
        $queue = $this->redisQueue();
        $this->seedRedis($store, self::body($attempts));
        $this->connect($queue);

        $this->work(1);
        $this->work(1);

        $this->assertRedisSettled();
    }

    /** The reserve script itself turns the counter into a float; the recovered reservation comes back that way. */
    public function test_a_redis_reservation_recovered_with_a_float_counter_is_failed(): void
    {
        $queue = $this->redisQueue();
        $this->seedRedis('list', self::body((string) PHP_INT_MAX));

        $this->assertNotNull($queue->pop());

        $base = 'queues:' . $this->redisQueueName;
        [$member] = $this->redis()->zrange($base . ':reserved', 0, -1);
        $this->assertIsFloat(json_decode($member, true)['attempts']);
        $this->redis()->zadd($base . ':reserved', [$member => 0]);

        $this->connect($queue);
        $this->work(1);

        $this->assertRedisSettled();
    }

    #[DataProvider('redisCounters')]
    public function test_an_unbounded_redis_worker_releases_the_message_without_overflowing(string $store, string $attempts): void
    {
        $queue = $this->redisQueue();
        $this->seedRedis($store, self::body($attempts));
        $this->connect($queue);

        $this->work(0);
        $this->work(0);

        $this->assertSame(0, $this->failedEvents);
        Exceptions::assertNotReported(\TypeError::class);
        Exceptions::assertNotReported(\ErrorException::class);
        $this->assertSame([PHP_INT_MAX, PHP_INT_MAX], OverflowOrderHandler::$attempts);
    }

    /**
     * Bodies the contract makes poison on Redis (broker-bindings.md section 1.1) that also carry a counter at or
     * beyond the limit.
     *
     * @return array<string, string>
     */
    private static function poisonBodies(): array
    {
        $max = (string) PHP_INT_MAX;

        return [
            'an infinite counter' => self::body('1e400'),
            'a negative infinite counter' => self::body('-1e400'),
            'an infinite number in data' => str_replace('"data":{}', '"data":{"x":1e400}', self::body($max)),
            'no identity' => str_replace('"job":"urn:babel:orders:created",', '', self::body($max)),
            'invalid UTF-8' => str_replace('"data":{}', "\"data\":{\"s\":\"\xff\"}", self::body($max)),
            'an unsupported schema version' => str_replace('"schema_version":1', '"schema_version":2', self::body($max)),
        ];
    }

    /**
     * @return array<string, array{string, string, int}> where the element waits, body, tries
     */
    public static function redisPoison(): array
    {
        $cases = [];

        foreach (['list', 'zset'] as $store) {
            foreach (self::poisonBodies() as $name => $body) {
                foreach ([0, 1, 3] as $tries) {
                    $cases["$store, $name, tries=$tries"] = [$store, $body, $tries];
                }
            }
        }

        return $cases;
    }

    /** The counter of a poison body must not make the worker fail it as exhausted before it is quarantined. */
    #[DataProvider('redisPoison')]
    public function test_a_redis_poison_body_is_dead_lettered_as_poison(string $store, string $body, int $tries): void
    {
        $queue = $this->redisQueue();
        $this->seedRedis($store, $body);
        $this->connect($queue);

        $this->work($tries);
        $this->work($tries);

        $this->assertSame([], OverflowOrderHandler::$attempts, 'the handler never runs');
        $this->assertSame(0, $this->failedEvents);
        Exceptions::assertReportedCount(0);
        $this->assertRedisEmpty();

        $records = $this->redis()->lrange('queues:' . $this->redisQueueName . '.dlq', 0, -1);
        $this->assertCount(1, $records);
        $this->assertStringContainsString('"reason":"poison"', $records[0]);
        $this->assertStringContainsString('"attempts":1,"lang":"php"}', $records[0]);
    }

    /**
     * With the DLQ disabled a poison body is failed into `failed_jobs` as poison, as before (GR-6).
     *
     * @return array<string, array{string, int}>
     */
    public static function redisPoisonWithoutDeadLetter(): array
    {
        $cases = [];

        foreach (['an infinite counter', 'an infinite number in data', 'invalid UTF-8', 'an unsupported schema version'] as $name) {
            foreach ([1, 3] as $tries) {
                $cases["$name, tries=$tries"] = [self::poisonBodies()[$name], $tries];
            }
        }

        return $cases;
    }

    #[DataProvider('redisPoisonWithoutDeadLetter')]
    public function test_a_redis_poison_body_takes_the_failed_path_when_the_dlq_is_disabled(string $body, int $tries): void
    {
        config(['babelqueue.dead_letter' => ['enabled' => false]]);
        $queue = $this->redisQueue();
        $this->seedRedis('list', $body);
        $this->connect($queue);

        $failures = [];
        $this->app['events']->listen(JobFailed::class, static function (JobFailed $event) use (&$failures): void {
            $failures[] = $event->exception::class;
        });

        $this->work($tries);
        $this->work($tries);

        $this->assertSame([], OverflowOrderHandler::$attempts);
        $this->assertSame([InvalidEnvelopeException::class], $failures);
        $this->assertRedisEmpty();
        $this->assertSame(0, $this->redis()->llen('queues:' . $this->redisQueueName . '.dlq'));
    }

    /** Identity-less is not poison with the DLQ disabled: the counter at the limit still bounds it. */
    public function test_a_redis_body_without_identity_is_still_failed_when_the_dlq_is_disabled(): void
    {
        config(['babelqueue.dead_letter' => ['enabled' => false]]);
        $queue = $this->redisQueue();
        $this->seedRedis('list', self::poisonBodies()['no identity']);
        $this->connect($queue);

        $this->work(3);
        $this->work(3);

        $this->assertSame(1, $this->failedEvents);
        Exceptions::assertReported(MaxAttemptsExceededException::class);
        $this->assertRedisEmpty();
    }

    private static function body(string $attempts): string
    {
        return '{"job":"urn:babel:orders:created","trace_id":"t-1","data":{},'
            . '"meta":{"id":"m-1","queue":"orders","lang":"php","schema_version":1,"created_at":1},"attempts":' . $attempts . '}';
    }

    private function assertFailedOnce(): void
    {
        $this->assertSame([], OverflowOrderHandler::$attempts, 'the handler never runs');
        $this->assertSame(1, $this->failedEvents);
        Exceptions::assertReported(MaxAttemptsExceededException::class);
        Exceptions::assertReportedCount(1);

        $this->assertCount(1, $this->deadLetters);
        // Not decoded as a whole: the record of an infinite counter keeps the literal.
        $this->assertStringContainsString('"reason":"failed"', $this->deadLetters[0]);
        $this->assertStringContainsString('"attempts":' . PHP_INT_MAX . ',"lang":"php"}', $this->deadLetters[0]);
    }

    private function assertRedisSettled(): void
    {
        $this->assertRedisEmpty();

        $this->deadLetters = $this->redis()->lrange('queues:' . $this->redisQueueName . '.dlq', 0, -1);
        $this->assertFailedOnce();
    }

    private function assertRedisEmpty(): void
    {
        $base = 'queues:' . $this->redisQueueName;

        $this->assertSame(0, $this->redis()->llen($base), 'ready');
        $this->assertSame(0, $this->redis()->zcard($base . ':delayed'), 'delayed');
        $this->assertSame(0, $this->redis()->zcard($base . ':reserved'), 'reserved');
    }

    private function work(int $tries): void
    {
        /** @var Worker $worker */
        $worker = $this->app->make('queue.worker');

        $worker->runNextJob('bq-overflow', $this->redisQueueName ?: 'orders', new WorkerOptions(sleep: 0, maxTries: $tries));
    }

    private function connect(QueueContract $queue): void
    {
        $queue->setContainer($this->app);

        $this->app['queue']->addConnector('bq-overflow-fake', static fn (): ConnectorInterface => new class($queue) implements ConnectorInterface {
            public function __construct(private QueueContract $queue)
            {
            }

            public function connect(array $config)
            {
                return $this->queue;
            }
        });

        config(['queue.connections.bq-overflow' => ['driver' => 'bq-overflow-fake']]);
    }

    /**
     * @param  array<string, mixed>  $headers
     */
    private function brokerQueue(string $driver, string $body, array $headers): QueueContract
    {
        $this->ready = [$body];

        return $driver === 'rabbitmq' ? $this->rabbitQueue($headers) : $this->artemisQueue($headers);
    }

    /**
     * @param  array<string, mixed>  $headers  of the first delivery
     */
    private function rabbitQueue(array $headers): BabelQueueRabbitQueue
    {
        $tag = 0;

        $channel = Mockery::mock(AMQPChannel::class);
        $channel->shouldReceive('is_open')->andReturn(true);
        $channel->shouldReceive('queue_declare')->andReturn(['orders', 0, 0]);
        $channel->shouldReceive('close');
        $channel->shouldReceive('basic_get')->andReturnUsing(function () use (&$headers, &$tag, $channel): ?AMQPMessage {
            $body = array_shift($this->ready);

            if ($body === null) {
                return null;
            }

            $message = new AMQPMessage($body, ['application_headers' => new AMQPTable($headers)]);
            $message->setChannel($channel);
            $message->setDeliveryInfo(++$tag, false, '', 'orders');
            $this->unacked++;

            return $message;
        });
        $channel->shouldReceive('basic_publish')->andReturnUsing(function (AMQPMessage $message, string $exchange, string $key) use (&$headers): void {
            if ($key === 'orders.dlq') {
                $this->deadLetters[] = $message->getBody();

                return;
            }

            $headers = $message->get('application_headers')->getNativeData();
            $this->republished[] = $headers;
            $this->ready[] = $message->getBody();
        });
        $channel->shouldReceive('basic_ack')->andReturnUsing(function (): void {
            $this->unacked--;
        });

        $connection = Mockery::mock(AbstractConnection::class);
        $connection->shouldReceive('isConnected')->andReturn(true);
        $connection->shouldReceive('channel')->andReturn($channel);
        $connection->shouldReceive('close');
        $connection->shouldReceive('isWriting')->andReturn(false);

        return new BabelQueueRabbitQueue(static fn () => $connection, ['queue' => 'orders']);
    }

    /**
     * @param  array<string, mixed>  $headers  of the first delivery
     */
    private function artemisQueue(array $headers): BabelQueueArtemisQueue
    {
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe');
        $stomp->shouldReceive('read')->andReturnUsing(function () use (&$headers): Frame|false {
            $body = array_shift($this->ready);

            if ($body === null) {
                return false;
            }

            $this->unacked++;

            return new Frame('MESSAGE', $headers, $body);
        });
        $stomp->shouldReceive('send')->andReturnUsing(function (string $destination, Message $message) use (&$headers): bool {
            if ($destination === 'orders.dlq') {
                $this->deadLetters[] = (string) $message->body;
            } else {
                $headers = $message->getHeaders();
                $this->republished[] = $headers;
                $this->ready[] = (string) $message->body;
            }

            return true;
        });
        $stomp->shouldReceive('ack')->andReturnUsing(function (): void {
            $this->unacked--;
        });

        return new BabelQueueArtemisQueue(static fn (): StatefulStomp => $stomp, ['queue' => 'orders']);
    }

    private function redisQueue(): BabelQueueRedisQueue
    {
        if (! getenv('BABELQUEUE_TEST_REDIS')) {
            $this->markTestSkipped('Set BABELQUEUE_TEST_REDIS to run the Redis attempts overflow tests.');
        }

        $this->redisQueueName = 'bqovf_' . bin2hex(random_bytes(4));
        $queue = new BabelQueueRedisQueue($this->app->make(RedisFactory::class), $this->redisQueueName, 'bqtest', 90, null, false, -1);
        $queue->setContainer($this->app);
        $queue->setConnectionName('bq-overflow');

        return $queue;
    }

    /** Put the element on the ready list, or in the `:reserved` sorted set with its deadline already passed. */
    private function seedRedis(string $store, string $body): void
    {
        $base = 'queues:' . $this->redisQueueName;

        if ($store === 'list') {
            $this->redis()->rpush($base, [$body]);

            return;
        }

        $this->redis()->zadd($base . ':reserved', [$body => 0]);
    }

    private function redis(): \Predis\ClientInterface
    {
        /** @var \Predis\ClientInterface $client */
        $client = $this->app['redis']->connection('bqtest')->client();

        return $client;
    }
}

final class OverflowOrderHandler
{
    /** @var list<int> `attempts()` as each run saw it */
    public static array $attempts = [];

    public function handle(PolyglotMessage $message): void
    {
        self::$attempts[] = $message->attempts();

        throw new RuntimeException('always fails');
    }
}
