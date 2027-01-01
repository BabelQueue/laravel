<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Feature;

use Aws\Result;
use Aws\Sqs\SqsClient;
use BabelQueue\Consumer\DeadLetterPublisher;
use BabelQueue\Contracts\PolyglotMessage;
use BabelQueue\Queue\BabelQueueSqsQueue;
use BabelQueue\Queue\Concerns\ParsesPolyglotEnvelope;
use BabelQueue\Queue\Jobs\BabelQueueSqsJob;
use BabelQueue\Tests\TestCase;
use Illuminate\Container\Container;
use Illuminate\Contracts\Queue\Factory as QueueFactory;
use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Queue\Jobs\Job;
use Illuminate\Queue\SqsQueue;
use Mockery;
use PHPUnit\Framework\Attributes\DataProvider;
use RuntimeException;

/**
 * Covers the cross-language dead-letter queue: the original envelope is preserved
 * and an additive "dead_letter" block is attached, so any SDK can triage it.
 */
final class DeadLetterPublisherTest extends TestCase
{
    public function test_disabled_dlq_is_a_noop(): void
    {
        $factory = Mockery::mock(QueueFactory::class);
        $factory->shouldNotReceive('connection');

        $dlq = new DeadLetterPublisher($factory, ['enabled' => false]);
        $dlq->publish($this->message('orders', 'bq-redis', '{"job":"urn:babel:orders:created","trace_id":"t1","data":{},"meta":{"id":"m1"},"attempts":3}'), 'failed');

        $this->assertFalse($dlq->enabled());
    }

    public function test_a_disabled_publisher_logs_the_silent_noop_of_an_unknown_urn_or_poison_message(): void
    {
        $factory = Mockery::mock(QueueFactory::class);
        $factory->shouldNotReceive('connection');
        $dlq = new DeadLetterPublisher($factory, ['enabled' => false]);

        $records = [];
        $logger = Mockery::mock(\Psr\Log\LoggerInterface::class);
        $logger->shouldReceive('warning')->andReturnUsing(function (string $text, array $context) use (&$records): void {
            $records[] = $context;
        });
        $this->app->instance('log', $logger);

        $body = '{"job":"urn:babel:orders:created","trace_id":"t1","data":{},"meta":{"id":"m1"},"attempts":3}';
        $dlq->publish($this->message('orders', 'bq-redis', $body), 'unknown_urn');
        $dlq->publish($this->message('orders', 'bq-redis', $body), 'poison');
        $dlq->publish($this->message('orders', 'bq-redis', $body), 'failed'); // failed_jobs keeps it: silent

        $this->assertCount(2, $records);
        $this->assertSame('dead_letter_disabled', $records[0]['reason']);
        $this->assertSame(['m1', 't1', 'orders'], [$records[1]['meta_id'], $records[1]['trace_id'], $records[1]['queue']]);
    }

    public function test_a_long_multibyte_field_of_the_terminal_drop_record_stays_valid_utf8(): void
    {
        $factory = Mockery::mock(QueueFactory::class);
        $factory->shouldNotReceive('connection');

        $records = [];
        $logger = Mockery::mock(\Psr\Log\LoggerInterface::class);
        $logger->shouldReceive('warning')->andReturnUsing(function (string $text, array $context) use (&$records): void {
            $records[] = [$text, $context];
        });
        $this->app->instance('log', $logger);

        // 255 ASCII bytes then a two-byte character: a byte cut at 256 would leave half of it (and break JSON log formatters).
        $id = str_repeat('a', 255) . 'é';
        $body = json_encode(['job' => 'urn:babel:orders:created', 'trace_id' => 't1', 'data' => new \stdClass(), 'meta' => ['id' => $id], 'attempts' => 0], JSON_UNESCAPED_UNICODE);

        (new DeadLetterPublisher($factory, ['enabled' => false]))->publish($this->message('orders', 'bq-redis', (string) $body), 'unknown_urn');

        $this->assertCount(1, $records);
        $this->assertSame(1, preg_match('//u', $records[0][0]), 'the text is valid UTF-8');
        $this->assertSame(str_repeat('a', 255), $records[0][1]['meta_id']);
        $this->assertNotFalse(json_encode($records[0][1]), 'the context survives a JSON formatter');
    }

    public function test_enabled_dlq_publishes_the_annotated_envelope(): void
    {
        $captured = null;
        $queue = Mockery::mock(QueueContract::class);
        $queue->shouldReceive('pushRaw')->once()->withArgs(function ($payload, $q) use (&$captured): bool {
            $captured = json_decode($payload, true);

            return $q === 'orders.dlq';
        })->andReturn('x');

        $factory = Mockery::mock(QueueFactory::class);
        $factory->shouldReceive('connection')->once()->with('bq-redis')->andReturn($queue);

        $dlq = new DeadLetterPublisher($factory, ['enabled' => true, 'suffix' => '.dlq']);
        $dlq->publish(
            $this->message('orders', 'bq-redis', '{"job":"urn:babel:orders:created","trace_id":"t1","data":{"order_id":7},"meta":{"id":"m1"},"attempts":3}'),
            'failed',
            new RuntimeException('boom'),
        );

        // Original envelope preserved verbatim …
        $this->assertSame('urn:babel:orders:created', $captured['job']);
        $this->assertSame('t1', $captured['trace_id']);
        $this->assertSame('m1', $captured['meta']['id']);
        // … plus the additive dead_letter block.
        $this->assertSame('failed', $captured['dead_letter']['reason']);
        $this->assertSame('orders', $captured['dead_letter']['original_queue']);
        $this->assertSame('boom', $captured['dead_letter']['error']);
        $this->assertSame(RuntimeException::class, $captured['dead_letter']['exception']);
        $this->assertSame('php', $captured['dead_letter']['lang']);
        $this->assertIsInt($captured['dead_letter']['failed_at']);
    }

    public function test_a_poison_body_is_dead_lettered_as_the_original_object_or_as_raw(): void
    {
        $cases = [
            // a list "data" is rejected by decode(): the original object is kept verbatim, not reshaped
            'list data' => ['{"job":"urn:a","timestamp":1,"data":[1,2]}', ['job' => 'urn:a', 'timestamp' => 1, 'data' => [1, 2]]],
            'not json' => ['not json', ['raw' => 'not json']],
        ];

        foreach ($cases as $name => [$body, $expected]) {
            $captured = null;
            $queue = Mockery::mock(QueueContract::class);
            $queue->shouldReceive('pushRaw')->once()->withArgs(function ($payload) use (&$captured): bool {
                $captured = json_decode($payload, true);

                return true;
            })->andReturn('x');
            $factory = Mockery::mock(QueueFactory::class);
            $factory->shouldReceive('connection')->once()->andReturn($queue);

            (new DeadLetterPublisher($factory, ['enabled' => true]))->publish($this->message('orders', 'bq-redis', $body), 'poison');

            $this->assertSame('poison', $captured['dead_letter']['reason'], $name);
            unset($captured['dead_letter']);
            $this->assertSame($expected, $captured, $name);
        }
    }

    public function test_a_poison_body_is_published_byte_exact_and_never_throws(): void
    {
        $cases = [
            'empty object stays an object' => ['{}', '{"dead_letter":{', null],
            'big integer stays exact' => ['{"job":"urn:a","data":{"n":12345678901234567890}}', '12345678901234567890}', null],
            'overflowing number is carried verbatim' => ['{"job":"urn:a","attempts":0,"data":{"x":1e400}}', '{"x":1e400}', null],
            'invalid utf-8 is carried as base64' => ["\xff\xfe\x00bad", '"raw":"' . base64_encode("\xff\xfe\x00bad") . '"', 'base64'],
            'invalid utf-8 inside an object' => ["{\"job\":\"\xff\"}", '"raw_encoding":"base64"', 'base64'],
        ];

        foreach ($cases as $name => [$body, $needle, $encoding]) {
            $payload = null;
            $queue = Mockery::mock(QueueContract::class);
            $queue->shouldReceive('pushRaw')->once()->withArgs(function ($p) use (&$payload): bool {
                $payload = $p;

                return true;
            })->andReturn('x');
            $factory = Mockery::mock(QueueFactory::class);
            $factory->shouldReceive('connection')->once()->andReturn($queue);

            (new DeadLetterPublisher($factory, ['enabled' => true]))->publish($this->message('orders', 'bq-redis', $body), 'poison');

            $this->assertIsString($payload, $name);
            $this->assertStringContainsString($needle, $payload, $name);
            $decoded = json_decode($payload);
            $this->assertNotNull($decoded, $name . ': the DLQ copy must be valid JSON');
            $this->assertSame('poison', $decoded->dead_letter->reason, $name);
            $this->assertSame($encoding, $decoded->raw_encoding ?? null, $name);
        }
    }

    public function test_explicit_dlq_queue_name_overrides_the_suffix(): void
    {
        $queue = Mockery::mock(QueueContract::class);
        $queue->shouldReceive('pushRaw')->once()->with(Mockery::type('string'), 'failures', [])->andReturn('x');

        $factory = Mockery::mock(QueueFactory::class);
        $factory->shouldReceive('connection')->once()->with('bq-redis')->andReturn($queue);

        $dlq = new DeadLetterPublisher($factory, ['enabled' => true, 'queue' => 'failures']);
        $dlq->publish($this->message('orders', 'bq-redis', '{"job":"u","data":{},"meta":{},"attempts":1}'), 'failed');
    }

    private const BODY = '{"job":"urn:babel:orders:created","trace_id":"t1","data":{},"meta":{"id":"m1"},"attempts":1}';

    /**
     * Publish `$body` through a publisher whose destination connection is `$destination`, returning the DLQ
     * queue name that `pushRaw()` received.
     *
     * @param  class-string<QueueContract>  $destination
     * @param  array<string, mixed>  $config
     */
    private function dlqTarget(string $destination, string $originalQueue, array $config = []): string
    {
        $target = null;
        $queue = Mockery::mock($destination);
        $queue->shouldReceive('pushRaw')->once()->withArgs(function ($payload, $q) use (&$target): bool {
            $target = $q;

            return true;
        })->andReturn('x');

        $factory = Mockery::mock(QueueFactory::class);
        $factory->shouldReceive('connection')->once()->andReturn($queue);

        (new DeadLetterPublisher($factory, ['enabled' => true] + $config))
            ->publish($this->message($originalQueue, 'bq-conn', self::BODY), 'failed');

        return (string) $target;
    }

    public function test_the_sqs_default_dlq_name_is_queue_dash_dlq(): void
    {
        $this->assertSame('orders-dlq', $this->dlqTarget(BabelQueueSqsQueue::class, 'orders'));
        $this->assertSame('orders-dlq', $this->dlqTarget(BabelQueueSqsQueue::class, 'orders', ['suffix' => null]));
    }

    public function test_the_sqs_default_dlq_name_of_a_fifo_queue_keeps_fifo_last(): void
    {
        $this->assertSame('orders-dlq.fifo', $this->dlqTarget(BabelQueueSqsQueue::class, 'orders.fifo'));
    }

    public function test_the_sqs_default_applies_to_the_last_segment_of_a_queue_url(): void
    {
        $this->assertSame(
            'https://sqs.eu-west-1.amazonaws.com/123456789012/orders-dlq',
            $this->dlqTarget(BabelQueueSqsQueue::class, 'https://sqs.eu-west-1.amazonaws.com/123456789012/orders'),
        );
        $this->assertSame(
            'https://sqs.eu-west-1.amazonaws.com/123456789012/orders-dlq.fifo',
            $this->dlqTarget(BabelQueueSqsQueue::class, 'https://sqs.eu-west-1.amazonaws.com/123456789012/orders.fifo'),
        );
    }

    public function test_the_stock_laravel_sqs_driver_gets_the_sqs_default_too(): void
    {
        $this->assertSame('orders-dlq', $this->dlqTarget(SqsQueue::class, 'orders'));
        $this->assertSame('orders-dlq.fifo', $this->dlqTarget(SqsQueue::class, 'orders.fifo'));
    }

    public function test_an_explicit_suffix_on_a_fifo_queue_goes_before_dot_fifo(): void
    {
        // `orders.fifo` + `-dlq` as written would be `orders.fifo-dlq`, a name SQS cannot create.
        $this->assertSame('orders-dlq.fifo', $this->dlqTarget(BabelQueueSqsQueue::class, 'orders.fifo', ['suffix' => '-dlq']));
        $this->assertSame('orders_dead.fifo', $this->dlqTarget(BabelQueueSqsQueue::class, 'orders.fifo', ['suffix' => '_dead']));
    }

    public function test_an_explicit_suffix_or_queue_name_wins_on_sqs(): void
    {
        $this->assertSame('orders.dlq', $this->dlqTarget(BabelQueueSqsQueue::class, 'orders', ['suffix' => '.dlq']));
        $this->assertSame('orders_dead', $this->dlqTarget(BabelQueueSqsQueue::class, 'orders', ['suffix' => '_dead']));
        $this->assertSame('orders_dead.fifo', $this->dlqTarget(BabelQueueSqsQueue::class, 'orders.fifo', ['suffix' => '_dead']));
        $this->assertSame('failures', $this->dlqTarget(BabelQueueSqsQueue::class, 'orders', ['queue' => 'failures']));
        $this->assertSame('failures.fifo', $this->dlqTarget(BabelQueueSqsQueue::class, 'orders.fifo', ['queue' => 'failures.fifo']));
    }

    public function test_every_other_driver_keeps_the_dot_dlq_default(): void
    {
        $this->assertSame('orders.dlq', $this->dlqTarget(QueueContract::class, 'orders'));
        $this->assertSame('orders.dlq', $this->dlqTarget(QueueContract::class, 'orders', ['suffix' => null]));
        $this->assertSame('orders.fifo.dlq', $this->dlqTarget(QueueContract::class, 'orders.fifo'));
    }

    public function test_the_default_follows_the_destination_connection_not_the_source(): void
    {
        // A message from a Redis connection dead-lettered onto an SQS connection gets the SQS name.
        $this->assertSame('orders-dlq', $this->dlqTarget(BabelQueueSqsQueue::class, 'orders', ['connection' => 'bq-sqs']));
    }

    /**
     * Publish `$body`, consumed from `$source`, through a real SQS queue over a mocked client, returning the
     * `sendMessage` arguments. With `$delivery` the message is an SQS one holding those raw fields, else it comes from
     * a source that is not SQS.
     *
     * @param  class-string<SqsQueue>  $driver
     * @param  array<string, string>|null  $delivery
     * @return array<string, mixed>
     */
    private function dlqSend(string $source, string $body, string $driver = BabelQueueSqsQueue::class, string $reason = 'failed', ?array $delivery = null): array
    {
        $sent = [];
        $sqs = Mockery::mock(SqsClient::class);
        $sqs->shouldReceive('sendMessage')->once()->andReturnUsing(function (array $args) use (&$sent): Result {
            $sent = $args;

            return new Result(['MessageId' => 'sqs-1']);
        });

        $queue = new $driver($sqs, 'orders', 'https://sqs.eu-west-1.amazonaws.com/123456789012');
        $queue->setContainer($this->app);

        $factory = Mockery::mock(QueueFactory::class);
        $factory->shouldReceive('connection')->once()->andReturn($queue);

        $message = $delivery === null
            ? $this->message($source, 'bq-sqs', $body)
            : new BabelQueueSqsJob($this->app, $sqs, ['Body' => $body, 'ReceiptHandle' => 'rh-1'] + $delivery, 'bq-sqs', $source);

        (new DeadLetterPublisher($factory, ['enabled' => true]))->publish($message, $reason);

        return $sent;
    }

    public function test_a_fifo_dlq_copy_of_a_message_from_outside_sqs_is_deduplicated_on_meta_id(): void
    {
        foreach ([BabelQueueSqsQueue::class, SqsQueue::class] as $driver) {
            $sent = $this->dlqSend('https://sqs.eu-west-1.amazonaws.com/123456789012/orders.fifo', self::BODY, $driver);

            $this->assertStringEndsWith('/orders-dlq.fifo', $sent['QueueUrl'], $driver);
            $this->assertSame('orders.fifo', $sent['MessageGroupId'], $driver);
            $this->assertSame('m1', $sent['MessageDeduplicationId'], $driver);
            $this->assertArrayNotHasKey('DelaySeconds', $sent, $driver);
        }
    }

    public function test_a_fifo_dlq_copy_of_a_body_without_a_usable_meta_id_is_deduplicated_on_its_bytes(): void
    {
        $bodies = [
            'not json' => 'not json',
            'list data' => '{"job":"urn:a","data":[1,2],"meta":{"id":"m1"}}',
            'no meta.id' => '{"job":"urn:a","data":{},"meta":{},"attempts":1}',
            'meta.id SQS would reject' => '{"job":"urn:a","data":{},"meta":{"id":"has space"},"attempts":1}',
            'meta.id too long' => '{"job":"urn:a","data":{},"meta":{"id":"'.str_repeat('a', 129).'"},"attempts":1}',
        ];

        foreach ($bodies as $name => $body) {
            $sent = $this->dlqSend('orders.fifo', $body, reason: 'poison');

            $this->assertSame('orders.fifo', $sent['MessageGroupId'], $name);
            $this->assertSame(hash('sha256', $body), $sent['MessageDeduplicationId'], $name);
        }
    }

    public function test_a_fifo_dlq_copy_of_an_sqs_delivery_is_deduplicated_on_its_message_id(): void
    {
        $source = 'https://sqs.eu-west-1.amazonaws.com/123456789012/orders.fifo';
        $send = fn (string $messageId, string $body = self::BODY): array => $this->dlqSend(
            $source,
            $body,
            delivery: ['MessageId' => $messageId],
        );

        // The same delivery written twice (a crash between the write and the delete) is one copy ...
        $this->assertSame('sqs-msg-1', $send('sqs-msg-1')['MessageDeduplicationId']);
        $this->assertSame('sqs-msg-1', $send('sqs-msg-1')['MessageDeduplicationId']);
        // ... while the same meta.id put back on the source queue is a new delivery, and keeps its own copy.
        $this->assertSame('sqs-msg-2', $send('sqs-msg-2')['MessageDeduplicationId']);

        $this->assertSame('sqs-msg-3', $send('sqs-msg-3', 'not json')['MessageDeduplicationId']);
        $this->assertSame('orders.fifo', $send('sqs-msg-1')['MessageGroupId']);
    }

    public function test_a_fifo_dlq_copy_of_an_sqs_delivery_without_a_message_id_falls_back(): void
    {
        $sent = $this->dlqSend('orders.fifo', self::BODY, delivery: []);
        $this->assertSame('m1', $sent['MessageDeduplicationId']);

        $sent = $this->dlqSend('orders.fifo', 'not json', delivery: ['MessageId' => '']);
        $this->assertSame(hash('sha256', 'not json'), $sent['MessageDeduplicationId']);
    }

    public function test_a_standard_sqs_dlq_copy_gets_neither_fifo_field(): void
    {
        $sent = $this->dlqSend('orders', self::BODY);

        $this->assertArrayNotHasKey('MessageGroupId', $sent);
        $this->assertArrayNotHasKey('MessageDeduplicationId', $sent);
    }

    /**
     * @return array<string, array{string, string}>
     */
    public static function sqsSourceQueues(): array
    {
        $prefix = 'https://sqs.eu-west-1.amazonaws.com/123456789012/';

        return [
            'standard' => [$prefix.'orders', 'orders'],
            'fifo' => [$prefix.'orders.fifo', 'orders.fifo'],
        ];
    }

    #[DataProvider('sqsSourceQueues')]
    public function test_the_record_of_an_sqs_delivery_names_the_queue_not_its_url(string $url, string $name): void
    {
        foreach (['failed' => self::BODY, 'poison' => 'not json'] as $reason => $body) {
            $sent = $this->dlqSend($url, $body, reason: $reason, delivery: ['MessageId' => 'sqs-msg-1']);

            $this->assertSame($name, json_decode($sent['MessageBody'], true)['dead_letter']['original_queue'], $reason);
            // The destination is still derived from the queue URL.
            $this->assertStringStartsWith('https://sqs.eu-west-1.amazonaws.com/123456789012/orders-dlq', $sent['QueueUrl'], $reason);
        }
    }

    private function message(string $queue, string $connection, string $body): PolyglotMessage
    {
        return new class($queue, $connection, $body, $this->app) extends Job implements PolyglotMessage {
            use ParsesPolyglotEnvelope;

            public function __construct(string $queue, string $connection, private string $body, Container $container)
            {
                $this->queue = $queue;
                $this->connectionName = $connection;
                $this->container = $container;
            }

            public function getRawBody(): string
            {
                return $this->body;
            }

            public function getJobId()
            {
                return $this->getMeta()['id'] ?? null;
            }

            public function attempts()
            {
                return 3;
            }
        };
    }
}
