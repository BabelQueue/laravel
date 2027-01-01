<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Feature;

use Aws\Result;
use Aws\Sqs\SqsClient;
use BabelQueue\Queue\BabelQueueSqsQueue;
use BabelQueue\Tests\TestCase;
use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Queue\Connectors\ConnectorInterface;
use Illuminate\Queue\Failed\FailedJobProviderInterface;
use Mockery;
use PHPUnit\Framework\Attributes\DataProvider;

/**
 * `queue:retry` onto an SQS FIFO queue, through the real command and the real queue over a mocked AWS client.
 */
final class BabelQueueRetryFifoTest extends TestCase
{
    private const PREFIX = 'https://sqs.eu-central-1.amazonaws.com/123456789012';

    private const BODY = '{"job":"urn:babel:orders:created","trace_id":"trace-9","data":{"order_id":7},'
        .'"meta":{"id":"msg-9","queue":"billing.fifo","lang":"php","schema_version":1,'
        .'"created_at":1749132727000},"attempts":2}';

    /**
     * Run `queue:retry` once per time on a failed job holding `$payload`, returning the `sendMessage` arguments.
     *
     * @return list<array<string, mixed>>
     */
    private function retry(string $payload, string $queue = self::PREFIX.'/orders.fifo', int $times = 1): array
    {
        $sent = [];
        $sqs = Mockery::mock(SqsClient::class);
        $sqs->shouldReceive('sendMessage')->times($times)->andReturnUsing(function (array $args) use (&$sent): Result {
            $sent[] = $args;

            return new Result(['MessageId' => 'sqs-1']);
        });

        $connection = new BabelQueueSqsQueue($sqs, 'orders', self::PREFIX);
        $this->app['config']->set('queue.connections.bqsqs', ['driver' => 'babelqueue-sqs']);
        $this->app['queue']->addConnector('babelqueue-sqs', fn () => new class($connection) implements ConnectorInterface
        {
            public function __construct(private readonly QueueContract $queue)
            {
            }

            public function connect(array $config)
            {
                return $this->queue;
            }
        });

        $failer = Mockery::mock(FailedJobProviderInterface::class);
        $failer->shouldReceive('find')->times($times)->andReturn(
            (object) ['id' => '1', 'connection' => 'bqsqs', 'queue' => $queue, 'payload' => $payload],
        );
        $failer->shouldReceive('forget')->times($times);
        $this->app->instance('queue.failer', $failer);

        for ($i = 0; $i < $times; $i++) {
            $this->artisan('queue:retry', ['id' => ['1']])->assertSuccessful()->run();
        }

        return $sent;
    }

    public function test_every_retry_of_a_polyglot_message_gets_a_new_deduplication_id(): void
    {
        $sent = $this->retry(self::BODY, times: 2);

        $this->assertNotSame($sent[0]['MessageDeduplicationId'], $sent[1]['MessageDeduplicationId']);

        foreach ($sent as $message) {
            $this->assertSame('billing.fifo', $message['MessageGroupId']);
            $this->assertNotSame('msg-9', $message['MessageDeduplicationId']);
            $this->assertNotSame('', $message['MessageDeduplicationId']);
            $this->assertSame('msg-9', $message['MessageAttributes']['bq-message-id']['StringValue']);
            $this->assertSame(str_replace('"attempts":2', '"attempts":0', self::BODY), $message['MessageBody']);
            $this->assertArrayNotHasKey('DelaySeconds', $message);
        }
    }

    /**
     * @return array<string, array{string}>
     */
    public static function bodiesWithoutAUsableMetaQueue(): array
    {
        return [
            'not json' => ['not json'],
            'no meta.queue' => ['{"job":"urn:a","data":{},"meta":{},"attempts":1}'],
            'meta.queue SQS would reject' => ['{"job":"urn:a","data":{},"meta":{"queue":"my orders"},"attempts":1}'],
        ];
    }

    #[DataProvider('bodiesWithoutAUsableMetaQueue')]
    public function test_a_body_without_a_usable_meta_queue_is_grouped_by_the_queue_name(string $body): void
    {
        $message = $this->retry($body)[0];

        $this->assertSame('orders.fifo', $message['MessageGroupId']);
        $this->assertNotSame('', $message['MessageDeduplicationId']);
    }

    public function test_a_meta_queue_holding_a_queue_url_is_grouped_by_its_name(): void
    {
        $body = '{"job":"urn:a","data":{},"meta":{"queue":"'.self::PREFIX.'/billing.fifo"},"attempts":1}';

        $this->assertSame('billing.fifo', $this->retry($body)[0]['MessageGroupId']);
    }

    public function test_an_envelope_with_a_command_key_is_not_taken_for_a_laravel_job(): void
    {
        $body = '{"job":"urn:a","data":{"command":"reboot"},"meta":{"queue":"billing.fifo"},"attempts":1}';

        $this->assertSame('billing.fifo', $this->retry($body)[0]['MessageGroupId']);
    }

    public function test_a_retry_onto_a_standard_queue_gets_neither_fifo_field(): void
    {
        $message = $this->retry(self::BODY, self::PREFIX.'/orders')[0];

        $this->assertArrayNotHasKey('MessageGroupId', $message);
        $this->assertArrayNotHasKey('MessageDeduplicationId', $message);
    }

    /**
     * A body shaped like a Laravel job around a serialized object, as anyone able to write to the queue could send.
     *
     * @return array<string, array{array<string, mixed>, string}>
     */
    public static function laravelShapedBodies(): array
    {
        return [
            'without meta, as a standard job' => [[], 'orders.fifo'],
            'with meta' => [['meta' => ['queue' => 'billing.fifo']], 'billing.fifo'],
        ];
    }

    /**
     * @param  array<string, mixed>  $extra
     */
    #[DataProvider('laravelShapedBodies')]
    public function test_a_laravel_shaped_body_is_sent_back_without_being_unserialized(array $extra, string $group): void
    {
        $payload = (string) json_encode([
            'uuid' => '0b7a4f3e-5a0f-4d0c-9d6e-3f1f0f4b7a11',
            'displayName' => RetryFifoSerializedProbe::class,
            'job' => 'Illuminate\\Queue\\CallQueuedHandler@call',
            'data' => [
                'commandName' => RetryFifoSerializedProbe::class,
                'command' => serialize(new RetryFifoSerializedProbe()),
            ],
            'attempts' => 0,
        ] + $extra);
        RetryFifoSerializedProbe::$revived = 0;

        $sent = $this->retry($payload, times: 2);

        $this->assertSame(0, RetryFifoSerializedProbe::$revived, 'the stored body must never be unserialized');
        $this->assertNotSame($sent[0]['MessageDeduplicationId'], $sent[1]['MessageDeduplicationId']);

        foreach ($sent as $message) {
            $this->assertSame($payload, $message['MessageBody']);
            $this->assertSame($group, $message['MessageGroupId']);
            $this->assertNotSame('', $message['MessageDeduplicationId']);
        }
    }
}

/** Counts how often an instance is rebuilt from its serialized form. */
final class RetryFifoSerializedProbe
{
    public static int $revived = 0;

    public string $messageGroup = 'customer-42';

    public function __wakeup(): void
    {
        self::$revived++;
    }

    public function deduplicationId(string $payload, string $queue): string
    {
        return 'laravel-order-7';
    }
}
