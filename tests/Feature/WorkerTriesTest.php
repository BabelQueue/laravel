<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Feature;

use Aws\Result;
use Aws\Sqs\SqsClient;
use BabelQueue\Contracts\PolyglotMessage;
use BabelQueue\Queue\BabelQueueArtemisQueue;
use BabelQueue\Queue\BabelQueueSqsQueue;
use BabelQueue\Tests\TestCase;
use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Queue\Connectors\ConnectorInterface;
use Illuminate\Queue\Events\JobFailed;
use Illuminate\Queue\Worker;
use Illuminate\Queue\WorkerOptions;
use Mockery;
use PHPUnit\Framework\Attributes\DataProvider;
use RuntimeException;
use Stomp\StatefulStomp;
use Stomp\Transport\Frame;
use Stomp\Transport\Message;

/**
 * `--tries=N` under Laravel's own {@see Worker}: a handler that always throws runs exactly N times, then the job is
 * failed. The SQS and Artemis brokers are in-memory fakes that redeliver the way the real ones do: SQS raises
 * `ApproximateReceiveCount` on every receive until the message is deleted, Artemis delivers whatever the driver
 * republished.
 */
final class WorkerTriesTest extends TestCase
{
    private const PREFIX = 'https://sqs.eu-central-1.amazonaws.com/123456789012';

    private const BODY = '{"job":"urn:babel:orders:created","trace_id":"t-1","data":{},'
        . '"meta":{"id":"m-1","queue":"orders","lang":"php","schema_version":1,"created_at":1},"attempts":0}';

    /** @var list<string> the bodies written to the dead-letter queue */
    private array $deadLetters = [];

    private int $failedEvents = 0;

    /** Whether the broker still holds the message. */
    private bool $pending = true;

    protected function setUp(): void
    {
        parent::setUp();

        AlwaysFailingOrderHandler::$attempts = [];
        AlwaysFailingOrderHandler::$failures = 0;

        config([
            'babelqueue.handlers' => ['urn:babel:orders:created' => AlwaysFailingOrderHandler::class],
            'babelqueue.dead_letter' => ['enabled' => true],
        ]);

        $this->app['events']->listen(JobFailed::class, function (): void {
            $this->failedEvents++;
        });
    }

    /**
     * @return array<string, array{string, int}>
     */
    public static function tries(): array
    {
        return [
            'sqs, one try' => ['sqs', 1],
            'sqs, three tries' => ['sqs', 3],
            'artemis, one try' => ['artemis', 1],
            'artemis, three tries' => ['artemis', 3],
        ];
    }

    #[DataProvider('tries')]
    public function test_the_handler_runs_exactly_as_many_times_as_tries(string $driver, int $tries): void
    {
        $this->connect($driver === 'sqs' ? $this->sqsQueue() : $this->artemisQueue());

        $this->work($tries);

        $this->assertSame(range(1, $tries), AlwaysFailingOrderHandler::$attempts, 'one run per try, counted from 1');
        $this->assertSame(1, $this->failedEvents, 'the job is failed');
        $this->assertSame(1, AlwaysFailingOrderHandler::$failures, 'the failed() hook ran');
        $this->assertFalse($this->pending, 'the message is gone from the queue');

        $this->assertCount(1, $this->deadLetters);
        $record = json_decode($this->deadLetters[0], true);
        $this->assertSame($tries, $record['dead_letter']['attempts']);
        $this->assertSame('orders', $record['dead_letter']['original_queue']);
        // Artemis republishes on release and keeps the envelope counter equal to `bq_attempts` (§7.5); an SQS release
        // leaves the body alone.
        $this->assertSame($driver === 'artemis' ? $tries - 1 : 0, $record['attempts']);
    }

    /**
     * A delivery the worker never settled (a timeout or a crash) comes back with the broker's own count raised: with
     * one try it is failed without running the handler again.
     *
     * @return array<string, array{string}>
     */
    public static function drivers(): array
    {
        return ['sqs' => ['sqs'], 'artemis' => ['artemis']];
    }

    #[DataProvider('drivers')]
    public function test_a_broker_redelivery_past_the_last_try_never_runs_the_handler(string $driver): void
    {
        $this->connect($driver === 'sqs' ? $this->sqsQueue(previousReceives: 1) : $this->artemisQueue(deliveryCount: 1));

        $this->work(1);

        $this->assertSame([], AlwaysFailingOrderHandler::$attempts);
        $this->assertSame(1, $this->failedEvents);
        $this->assertFalse($this->pending);
    }

    /**
     * @return array<string, array{string, string, array<string, string>}> driver, body `attempts` literal, frame headers
     */
    public static function countersAtTheIntegerLimit(): array
    {
        $max = (string) PHP_INT_MAX;
        $beyond = '99999999999999999999';

        return [
            'sqs, body integer' => ['sqs', $max, []],
            'sqs, body string above the limit' => ['sqs', '"' . $beyond . '"', []],
            'artemis, body integer' => ['artemis', $max, []],
            'artemis, body string above the limit' => ['artemis', '"' . $beyond . '"', []],
            'artemis, bq_attempts header' => ['artemis', '0', ['bq_attempts' => $max]],
            'artemis, bq_attempts header above the limit' => ['artemis', '0', ['bq_attempts' => $beyond]],
            'artemis, delivery-count header' => ['artemis', '0', ['delivery-count' => $max]],
        ];
    }

    /**
     * The count of this delivery must not overflow into a float: the TypeError would leave the message neither
     * failed nor released, to be redelivered for ever.
     *
     * @param  array<string, string>  $headers
     */
    #[DataProvider('countersAtTheIntegerLimit')]
    public function test_a_counter_at_the_integer_limit_is_failed_at_once(string $driver, string $attempts, array $headers): void
    {
        $body = str_replace('"attempts":0', '"attempts":' . $attempts, self::BODY);
        $this->connect($driver === 'sqs' ? $this->sqsQueue(body: $body) : $this->artemisQueue(body: $body, headers: $headers));

        $this->work(1);

        $this->assertSame([], AlwaysFailingOrderHandler::$attempts);
        $this->assertSame(1, $this->failedEvents);
        $this->assertFalse($this->pending);
        $this->assertCount(1, $this->deadLetters);
        $this->assertSame(PHP_INT_MAX, json_decode($this->deadLetters[0], true)['dead_letter']['attempts']);
    }

    private function work(int $tries): void
    {
        /** @var Worker $worker */
        $worker = $this->app->make('queue.worker');
        $options = new WorkerOptions(sleep: 0, maxTries: $tries);

        // Bounded: a driver that never reaches the last try would otherwise loop forever.
        for ($i = 0; $i < 10 && $this->pending; $i++) {
            $worker->runNextJob('bq-tries', 'orders', $options);
        }
    }

    private function connect(QueueContract $queue): void
    {
        $this->app['queue']->addConnector('bq-tries-fake', static fn (): ConnectorInterface => new class($queue) implements ConnectorInterface {
            public function __construct(private QueueContract $queue)
            {
            }

            public function connect(array $config)
            {
                return $this->queue;
            }
        });

        config(['queue.connections.bq-tries' => ['driver' => 'bq-tries-fake']]);
    }

    private function sqsQueue(int $previousReceives = 0, string $body = self::BODY): BabelQueueSqsQueue
    {
        $receives = $previousReceives;

        $sqs = Mockery::mock(SqsClient::class);
        $sqs->shouldReceive('receiveMessage')->andReturnUsing(function () use (&$receives, $body): Result {
            return new Result(['Messages' => $this->pending ? [[
                'Body' => $body,
                'ReceiptHandle' => 'rh-' . ++$receives,
                'MessageId' => 'sqs-1',
                'Attributes' => ['ApproximateReceiveCount' => (string) $receives],
            ]] : null]);
        });
        $sqs->shouldReceive('changeMessageVisibility');
        $sqs->shouldReceive('deleteMessage')->andReturnUsing(function (): void {
            $this->pending = false;
        });
        $sqs->shouldReceive('sendMessage')->andReturnUsing(function (array $args): Result {
            $this->assertSame(self::PREFIX . '/orders-dlq', $args['QueueUrl'], 'only the dead-letter queue is written');
            $this->deadLetters[] = $args['MessageBody'];

            return new Result(['MessageId' => 'sqs-dlq']);
        });

        return new BabelQueueSqsQueue($sqs, 'orders', self::PREFIX, '', null);
    }

    /**
     * @param  array<string, string>  $headers
     */
    private function artemisQueue(int $deliveryCount = 0, string $body = self::BODY, array $headers = []): BabelQueueArtemisQueue
    {
        $frames = [new Frame('MESSAGE', $headers + ['message-id' => 'stomp-1', 'delivery-count' => (string) $deliveryCount], $body)];
        $unacked = 0;

        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe');
        $stomp->shouldReceive('read')->andReturnUsing(function () use (&$frames, &$unacked): Frame|false {
            $frame = array_shift($frames);

            if ($frame === null) {
                return false;
            }

            $unacked++;

            return $frame;
        });
        $stomp->shouldReceive('send')->andReturnUsing(function (string $destination, Message $message) use (&$frames): bool {
            if ($destination === 'orders.dlq') {
                $this->deadLetters[] = (string) $message->body;
            } else {
                $this->assertSame('orders', $destination);
                $frames[] = new Frame('MESSAGE', $message->getHeaders(), (string) $message->body);
            }

            return true;
        });
        $stomp->shouldReceive('ack')->andReturnUsing(function () use (&$frames, &$unacked): void {
            $unacked--;
            $this->pending = $frames !== [] || $unacked > 0;
        });

        return new BabelQueueArtemisQueue(static fn (): StatefulStomp => $stomp, ['queue' => 'orders']);
    }
}

final class AlwaysFailingOrderHandler
{
    /** @var list<int> `attempts()` as each run saw it */
    public static array $attempts = [];

    public static int $failures = 0;

    public function handle(PolyglotMessage $message): void
    {
        self::$attempts[] = $message->attempts();

        throw new RuntimeException('always fails');
    }

    public function failed(): void
    {
        self::$failures++;
    }
}
