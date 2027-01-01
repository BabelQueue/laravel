<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Feature;

use Aws\Result;
use Aws\Sqs\SqsClient;
use BabelQueue\Contracts\ShouldQueuePolyglot;
use BabelQueue\Exceptions\BabelQueueException;
use BabelQueue\Producer\Publisher;
use BabelQueue\Queue\BabelQueueArtemisQueue;
use BabelQueue\Queue\BabelQueueRabbitQueue;
use BabelQueue\Queue\BabelQueueRedisQueue;
use BabelQueue\Queue\BabelQueueSqsQueue;
use BabelQueue\Tests\TestCase;
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\Factory as QueueFactory;
use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Contracts\Queue\ShouldQueueAfterCommit;
use Illuminate\Contracts\Redis\Factory as RedisFactory;
use Illuminate\Queue\Events\JobQueued;
use Illuminate\Queue\Events\JobQueueing;
use Illuminate\Redis\Connections\Connection as RedisConnection;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Event;
use Mockery;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Message\AMQPMessage;
use PHPUnit\Framework\Attributes\DataProvider;
use Stomp\StatefulStomp;
use Stomp\Transport\Message;

/**
 * `after_commit`, `ShouldQueueAfterCommit` and the job's `afterCommit` property on all four drivers, for `push()`
 * and `later()`, with real database transactions (SQLite) and a recording broker client per driver.
 */
final class AfterCommitTest extends TestCase
{
    private const DELAY = 60;

    /** @var list<array{body: string, delay: int}> every message handed to the broker client, delay in seconds */
    private array $sent = [];

    /** @param \Illuminate\Foundation\Application $app */
    protected function defineEnvironment($app): void
    {
        $app['config']->set('database.default', 'bqsqlite');
        $app['config']->set('database.connections.bqsqlite', ['driver' => 'sqlite', 'database' => ':memory:']);
    }

    /** @return iterable<string, array{0: string, 1: string, 2: bool}> driver, method, whether the job is polyglot */
    public static function routes(): iterable
    {
        foreach (['redis', 'sqs', 'rabbitmq', 'artemis'] as $driver) {
            // Redis and SQS send a standard job on Laravel's own path; the other two are BabelQueue's code.
            $kinds = in_array($driver, ['rabbitmq', 'artemis'], true) ? [true, false] : [true];

            foreach ($kinds as $polyglot) {
                foreach (['push', 'later'] as $method) {
                    yield sprintf('%s %s %s', $driver, $polyglot ? 'polyglot' : 'standard', $method)
                        => [$driver, $method, $polyglot];
                }
            }
        }
    }

    /** @return iterable<string, array{0: string}> */
    public static function drivers(): iterable
    {
        foreach (['redis', 'sqs', 'rabbitmq', 'artemis'] as $driver) {
            yield $driver => [$driver];
        }
    }

    #[DataProvider('routes')]
    public function test_the_message_is_sent_once_and_only_after_the_commit(string $driver, string $method, bool $polyglot): void
    {
        $queue = $this->queue($driver, true);
        $job = $polyglot ? new AfterCommitOrderJob() : new AfterCommitPlainJob();

        DB::beginTransaction();
        $id = $this->send($queue, $method, $job);
        $this->assertSame([], $this->sent);

        usleep(5000);
        $committedAt = (int) floor(microtime(true) * 1000);
        DB::commit();

        $this->assertCount(1, $this->sent);
        $this->assertDelay($method, $this->sent[0]['delay']);

        if ($polyglot) {
            $envelope = $this->envelope(0);
            $this->assertSame('urn:babel:orders:created', $envelope['job']);
            $this->assertSame($envelope['meta']['id'], $id);
            // The envelope is the one built by the call, not one built at the commit.
            $this->assertLessThan($committedAt, $envelope['meta']['created_at']);
        } else {
            $this->assertSame(AfterCommitPlainJob::class, $this->envelope(0)['displayName']);
        }
    }

    #[DataProvider('routes')]
    public function test_a_rolled_back_transaction_sends_nothing(string $driver, string $method, bool $polyglot): void
    {
        $queue = $this->queue($driver, true);

        DB::beginTransaction();
        $id = $this->send($queue, $method, $polyglot ? new AfterCommitOrderJob() : new AfterCommitPlainJob());
        DB::rollBack();

        // A later, unrelated transaction must not flush the discarded send either.
        DB::transaction(static function (): void {
        });

        $this->assertSame([], $this->sent);

        if ($polyglot) {
            $this->assertIsString($id);
            $this->assertNotSame('', $id);
        }
    }

    #[DataProvider('routes')]
    public function test_with_after_commit_off_the_message_is_sent_at_once(string $driver, string $method, bool $polyglot): void
    {
        $queue = $this->queue($driver, false);

        DB::beginTransaction();
        $this->send($queue, $method, $polyglot ? new AfterCommitOrderJob() : new AfterCommitPlainJob());
        $this->assertCount(1, $this->sent);
        DB::rollBack();

        $this->assertDelay($method, $this->sent[0]['delay']);
    }

    #[DataProvider('routes')]
    public function test_with_after_commit_on_and_no_transaction_the_message_is_sent_at_once(
        string $driver,
        string $method,
        bool $polyglot,
    ): void {
        $queue = $this->queue($driver, true);

        $id = $this->send($queue, $method, $polyglot ? new AfterCommitOrderJob() : new AfterCommitPlainJob());

        $this->assertCount(1, $this->sent);

        if ($polyglot) {
            $this->assertSame($this->envelope(0)['meta']['id'], $id);
        }
    }

    #[DataProvider('routes')]
    public function test_a_should_queue_after_commit_job_waits_on_a_connection_without_the_setting(
        string $driver,
        string $method,
        bool $polyglot,
    ): void {
        $queue = $this->queue($driver, false);

        DB::beginTransaction();
        $this->send($queue, $method, $polyglot ? new AfterCommitContractOrderJob() : new AfterCommitContractPlainJob());
        $this->assertSame([], $this->sent);
        DB::commit();

        $this->assertCount(1, $this->sent);
    }

    #[DataProvider('routes')]
    public function test_the_jobs_after_commit_property_overrides_the_connection_setting(
        string $driver,
        string $method,
        bool $polyglot,
    ): void {
        $job = static fn () => $polyglot ? new AfterCommitOrderJob() : new AfterCommitPlainJob();

        DB::beginTransaction();
        $this->send($this->queue($driver, true), $method, $job()->beforeCommit());
        $this->assertCount(1, $this->sent);

        $this->send($this->queue($driver, false), $method, $job()->afterCommit());
        $this->assertCount(1, $this->sent);
        DB::commit();

        $this->assertCount(2, $this->sent);
    }

    #[DataProvider('routes')]
    public function test_the_queueing_events_are_raised_at_send_time_with_a_readable_payload(
        string $driver,
        string $method,
        bool $polyglot,
    ): void {
        $queueing = [];
        $queued = [];
        Event::listen(JobQueueing::class, function (JobQueueing $event) use (&$queueing): void {
            $queueing[] = $event;
        });
        Event::listen(JobQueued::class, function (JobQueued $event) use (&$queued): void {
            $queued[] = $event;
        });

        $queue = $this->queue($driver, true);

        DB::beginTransaction();
        $id = $this->send($queue, $method, $polyglot ? new AfterCommitOrderJob() : new AfterCommitPlainJob());
        $this->assertCount(0, $queueing);
        DB::commit();

        $this->assertCount(1, $queueing);
        $this->assertCount(1, $queued);
        $this->assertSame($this->envelope(0), $queueing[0]->payload());
        $this->assertSame($this->envelope(0), $queued[0]->payload());

        if ($polyglot) {
            $this->assertSame($id, $queued[0]->id);
        }
    }

    #[DataProvider('drivers')]
    public function test_publisher_returns_the_id_of_the_message_sent_by_the_commit(string $driver): void
    {
        $factory = Mockery::mock(QueueFactory::class);
        $factory->shouldReceive('connection')->andReturn($this->queue($driver, true));
        $publisher = new Publisher($factory);

        DB::beginTransaction();
        $published = $publisher->publish('urn:babel:orders:created', ['order_id' => 7]);
        $delayed = $publisher->later(self::DELAY, 'urn:babel:orders:created', ['order_id' => 7]);
        $this->assertSame([], $this->sent);
        DB::commit();

        $this->assertNotSame('', $published);
        $this->assertNotSame('', $delayed);
        $this->assertSame([$published, $delayed], [$this->envelope(0)['meta']['id'], $this->envelope(1)['meta']['id']]);
    }

    /** @return iterable<string, array{0: string, 1: array<string, mixed>, 2: int, 3: bool}> */
    public static function impossibleDelays(): iterable
    {
        yield 'sqs over 900 seconds' => ['sqs', [], 901, true];
        yield 'sqs fifo per-message delay' => ['sqs', ['queue' => 'orders.fifo'], 10, true];
        yield 'rabbitmq direct exchange, polyglot' => ['rabbitmq', ['exchange' => '', 'exchange_type' => 'direct'], 10, true];
        yield 'rabbitmq direct exchange, standard' => ['rabbitmq', ['exchange' => '', 'exchange_type' => 'direct'], 10, false];
    }

    /** @param array<string, mixed> $config */
    #[DataProvider('impossibleDelays')]
    public function test_a_delay_the_broker_cannot_honour_is_rejected_by_the_call_itself(
        string $driver,
        array $config,
        int $delay,
        bool $polyglot,
    ): void {
        $queue = $this->queue($driver, true, $config);

        DB::beginTransaction();

        try {
            $queue->later($delay, $polyglot ? new AfterCommitOrderJob() : new AfterCommitPlainJob());
            $this->fail('The delay should have been rejected inside the transaction.');
        } catch (BabelQueueException) {
            $this->addToAssertionCount(1);
        }

        DB::commit();

        $this->assertSame([], $this->sent);
    }

    #[DataProvider('drivers')]
    public function test_a_date_delay_is_measured_when_the_message_is_sent(string $driver): void
    {
        $this->freezeTime();
        $queue = $this->queue($driver, true);

        DB::beginTransaction();
        $queue->later(now()->addSeconds(600), new AfterCommitOrderJob());
        $this->travel(100)->seconds();
        DB::commit();

        // 100 of the 600 seconds passed before the commit.
        $this->assertSame(500, $this->sent[0]['delay']);
    }

    private function send(QueueContract $queue, string $method, object $job): mixed
    {
        return $method === 'push' ? $queue->push($job) : $queue->later(self::DELAY, $job);
    }

    private function assertDelay(string $method, int $seconds): void
    {
        if ($method === 'push') {
            $this->assertSame(0, $seconds);

            return;
        }

        // Redis scores are whole epoch seconds, so the remaining time can be one off.
        $this->assertGreaterThanOrEqual(self::DELAY - 1, $seconds);
        $this->assertLessThanOrEqual(self::DELAY, $seconds);
    }

    /** @return array<string, mixed> */
    private function envelope(int $index): array
    {
        return json_decode($this->sent[$index]['body'], true, flags: JSON_THROW_ON_ERROR);
    }

    /** @param array<string, mixed> $config */
    private function queue(string $driver, bool $afterCommit, array $config = []): QueueContract
    {
        $queue = match ($driver) {
            'redis' => $this->redisQueue($afterCommit),
            'sqs' => $this->sqsQueue($afterCommit, $config),
            'rabbitmq' => $this->rabbitQueue($afterCommit, $config),
            'artemis' => $this->artemisQueue($afterCommit),
        };

        $queue->setContainer($this->app);
        $queue->setConnectionName('babelqueue-' . $driver);

        return $queue;
    }

    private function redisQueue(bool $afterCommit): BabelQueueRedisQueue
    {
        $connection = Mockery::mock(RedisConnection::class);
        $connection->shouldReceive('eval')->andReturnUsing(function (string $script, int $keys, mixed ...$arguments): int {
            // Ready push: [queue, notify, body]. Delayed push: [queue:delayed, score, body].
            $this->sent[] = [
                'body' => (string) $arguments[2],
                'delay' => $keys === 1 ? (int) $arguments[1] - now()->getTimestamp() : 0,
            ];

            return 1;
        });
        // Laravel 11 writes the delayed set with ZADD instead of a script.
        $connection->shouldReceive('zadd')->andReturnUsing(function (string $key, int $score, string $body): int {
            $this->sent[] = ['body' => $body, 'delay' => $score - now()->getTimestamp()];

            return 1;
        });
        $factory = Mockery::mock(RedisFactory::class);
        $factory->shouldReceive('connection')->andReturn($connection);

        return new BabelQueueRedisQueue($factory, 'orders', null, 90, null, $afterCommit);
    }

    /** @param array<string, mixed> $config */
    private function sqsQueue(bool $afterCommit, array $config): BabelQueueSqsQueue
    {
        $sqs = Mockery::mock(SqsClient::class);
        $sqs->shouldReceive('sendMessage')->andReturnUsing(function (array $arguments): Result {
            $this->sent[] = ['body' => $arguments['MessageBody'], 'delay' => $arguments['DelaySeconds'] ?? 0];

            return new Result(['MessageId' => 'sqs-1']);
        });

        return new BabelQueueSqsQueue(
            $sqs,
            $config['queue'] ?? 'orders',
            'https://sqs.eu-central-1.amazonaws.com/123456789012',
            '',
            $afterCommit,
        );
    }

    /** @param array<string, mixed> $config */
    private function rabbitQueue(bool $afterCommit, array $config): BabelQueueRabbitQueue
    {
        $channel = Mockery::mock(AMQPChannel::class);
        $channel->shouldReceive('is_open')->andReturn(true);
        $channel->shouldReceive('queue_declare', 'exchange_declare', 'queue_bind', 'close');
        $channel->shouldReceive('basic_publish')->andReturnUsing(function (AMQPMessage $message): void {
            $headers = $message->get('application_headers')->getNativeData();

            $this->sent[] = ['body' => $message->getBody(), 'delay' => intdiv($headers['x-delay'] ?? 0, 1000)];
        });

        $connection = Mockery::mock(AbstractConnection::class);
        $connection->shouldReceive('isConnected')->andReturn(true);
        $connection->shouldReceive('channel')->andReturn($channel);
        $connection->shouldReceive('close');

        return new BabelQueueRabbitQueue(static fn () => $connection, $config + [
            'queue' => 'orders',
            'exchange' => 'bq.delayed',
            'exchange_type' => 'x-delayed-message',
            'after_commit' => $afterCommit,
        ]);
    }

    private function artemisQueue(bool $afterCommit): BabelQueueArtemisQueue
    {
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('send')->andReturnUsing(function (string $destination, Message $message): bool {
            $this->sent[] = [
                'body' => (string) $message->body,
                'delay' => intdiv((int) ($message['AMQ_SCHEDULED_DELAY'] ?? 0), 1000),
            ];

            return true;
        });

        return new BabelQueueArtemisQueue(static fn () => $stomp, ['queue' => 'orders', 'after_commit' => $afterCommit]);
    }
}

class AfterCommitOrderJob implements ShouldQueuePolyglot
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

final class AfterCommitContractOrderJob extends AfterCommitOrderJob implements ShouldQueueAfterCommit
{
}

class AfterCommitPlainJob
{
    use Queueable;

    public function handle(): void
    {
    }
}

final class AfterCommitContractPlainJob extends AfterCommitPlainJob implements ShouldQueueAfterCommit
{
}
