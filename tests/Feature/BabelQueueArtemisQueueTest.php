<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Feature;

use BabelQueue\Codec\EnvelopeCodec;
use BabelQueue\Contracts\ShouldQueuePolyglot;
use BabelQueue\Exceptions\InvalidEnvelopeException;
use BabelQueue\Queue\BabelQueueArtemisQueue;
use BabelQueue\Queue\Connectors\BabelQueueArtemisConnector;
use BabelQueue\Queue\Jobs\BabelQueueArtemisJob;
use BabelQueue\Tests\TestCase;
use BabelQueue\Validation\EnvelopeValidator;
use Mockery;
use PHPUnit\Framework\Attributes\DataProvider;
use Stomp\Client;
use Stomp\StatefulStomp;
use Stomp\Transport\Frame;
use Stomp\Transport\Message;
use Stomp\Transport\Parser;

/**
 * The Artemis (STOMP) driver, exercised against a mocked STOMP client (no broker): the produce
 * path (canonical envelope + §7 STOMP headers), the consume path (subscribe → read → job →
 * ack/release), the Artemis scheduled delay and the destination prefix.
 */
final class BabelQueueArtemisQueueTest extends TestCase
{
    /** @param array<string,mixed> $config */
    private function makeQueue(StatefulStomp $stomp, array $config = []): BabelQueueArtemisQueue
    {
        $queue = new BabelQueueArtemisQueue(static fn () => $stomp, array_merge(['queue' => 'orders'], $config));
        $queue->setContainer($this->app);
        $queue->setConnectionName('babelqueue-artemis');

        return $queue;
    }

    public function test_push_sends_the_canonical_envelope_with_contract_stomp_headers(): void
    {
        $captured = null;
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('send')->once()->with(
            'orders',
            Mockery::on(function (Message $m) use (&$captured): bool {
                $captured = $m;

                return true;
            }),
        );

        $id = $this->makeQueue($stomp)->push(new ArtemisOrderJob());

        $this->assertNotSame('', $id);
        $env = json_decode((string) $captured->body, true);
        $this->assertSame('urn:babel:orders:created', $env['job']);
        $this->assertSame(['order_id' => 7], $env['data']);
        $this->assertSame($id, $env['meta']['id']);

        $this->assertSame('application/json', $captured['content-type']);
        $this->assertSame('babelqueue', $captured['bq_app_id']);
        $this->assertSame($env['trace_id'], $captured['correlation-id']);
        $this->assertSame('1', $captured['bq_schema_version']);
        $this->assertSame('php', $captured['bq_source_lang']);
        $this->assertSame('0', $captured['bq_attempts']);
    }

    public function test_push_raw_sends_and_returns_the_payload_id(): void
    {
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('send')->once();

        $payload = EnvelopeCodec::encode(EnvelopeCodec::fromJob(new ArtemisOrderJob(), 'orders'));
        $id = $this->makeQueue($stomp)->pushRaw($payload, 'orders');

        $this->assertSame(json_decode($payload, true)['meta']['id'], $id);
    }

    public function test_push_raw_returns_null_for_a_non_string_id(): void
    {
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('send')->once();

        $this->assertNull($this->makeQueue($stomp)->pushRaw('{"meta":{"id":5}}', 'orders'));
    }

    public function test_push_of_a_standard_job_falls_back_to_raw_send(): void
    {
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('send')->once();

        $this->makeQueue($stomp)->push(new ArtemisPlainJob());
        $this->addToAssertionCount(1);
    }

    public function test_later_sets_the_artemis_scheduled_delay_header(): void
    {
        $captured = null;
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('send')->once()->with(
            'orders',
            Mockery::on(function (Message $m) use (&$captured): bool {
                $captured = $m;

                return true;
            }),
        );

        $this->makeQueue($stomp)->later(5, new ArtemisOrderJob());

        $this->assertSame('5000', $captured['AMQ_SCHEDULED_DELAY']);
    }

    public function test_pop_with_no_frame_returns_null(): void
    {
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe')->once()->with('orders', null, 'client-individual');
        $stomp->shouldReceive('read')->once()->andReturn(false);

        $this->assertNull($this->makeQueue($stomp)->pop('orders'));
    }

    public function test_pop_wraps_a_frame_and_delete_acks_it(): void
    {
        $body = EnvelopeCodec::encode(EnvelopeCodec::fromJob(new ArtemisOrderJob(), 'orders'));
        $frame = new Frame('MESSAGE', ['message-id' => 'stomp-1'], $body);

        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe')->once()->with('orders', null, 'client-individual');
        $stomp->shouldReceive('read')->once()->andReturn($frame);
        $stomp->shouldReceive('ack')->once()->with($frame);

        $job = $this->makeQueue($stomp)->pop('orders');

        $this->assertInstanceOf(BabelQueueArtemisJob::class, $job);
        $this->assertSame($body, $job->getRawBody());
        $this->assertSame(json_decode($body, true)['meta']['id'], $job->getJobId()); // meta.id wins over message-id
        $this->assertSame(1, $job->attempts()); // no prior bq_attempts header, delivery-count absent → this delivery only
        $job->delete();
    }

    public function test_release_republishes_with_incremented_attempts_then_acks(): void
    {
        $body = EnvelopeCodec::encode(EnvelopeCodec::fromJob(new ArtemisOrderJob(), 'orders'));
        $frame = new Frame('MESSAGE', ['correlation-id' => 'trace-1', 'bq_attempts' => '2'], $body);

        $captured = null;
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe')->once();
        $stomp->shouldReceive('read')->once()->andReturn($frame);
        $stomp->shouldReceive('send')->once()->with(
            'orders',
            Mockery::on(function (Message $m) use (&$captured): bool {
                $captured = $m;

                return true;
            }),
        );
        $stomp->shouldReceive('ack')->once()->with($frame);

        $job = $this->makeQueue($stomp)->pop('orders');
        $this->assertSame(3, $job->attempts()); // prior 2 (bq_attempts) + this delivery
        $job->release();

        $this->assertSame('3', $captured['bq_attempts']);
        $this->assertSame('trace-1', $captured['correlation-id']); // trace id preserved across retry
    }

    /** With unlimited tries a counter at the limit is released: the written value stays an integer. */
    public function test_release_of_a_counter_at_the_integer_limit_writes_an_integer(): void
    {
        $body = EnvelopeCodec::encode(EnvelopeCodec::fromJob(new ArtemisOrderJob(), 'orders'));
        $frame = new Frame('MESSAGE', ['bq_attempts' => (string) PHP_INT_MAX], $body);

        $captured = null;
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe')->once();
        $stomp->shouldReceive('read')->once()->andReturn($frame);
        $stomp->shouldReceive('send')->once()->with(
            'orders',
            Mockery::on(function (Message $m) use (&$captured): bool {
                $captured = $m;

                return true;
            }),
        );
        $stomp->shouldReceive('ack')->once()->with($frame);

        $this->makeQueue($stomp)->pop('orders')->release();

        $this->assertSame((string) PHP_INT_MAX, $captured['bq_attempts']);
    }

    public function test_release_rewrites_nothing_but_the_attempts_counter(): void
    {
        $body = '{"job":"urn:babel:orders:created","trace_id":"trace-1","data":{"filters":{},"big":12345678901234567890},'
            . '"meta":{"id":"m-1","schema_version":1,"ext":{"acme":{}}},"attempts":0,"extra":{}}';
        $frame = new Frame('MESSAGE', ['correlation-id' => 'trace-1'], $body);

        $captured = null;
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe')->once();
        $stomp->shouldReceive('read')->once()->andReturn($frame);
        $stomp->shouldReceive('send')->once()->with(
            'orders',
            Mockery::on(function (Message $m) use (&$captured): bool {
                $captured = $m;

                return true;
            }),
        );
        $stomp->shouldReceive('ack')->once()->with($frame);

        $this->makeQueue($stomp)->pop('orders')->release();

        $this->assertSame(str_replace('"attempts":0', '"attempts":1', $body), (string) $captured->body);
    }

    public function test_release_moves_an_inbound_urn_alias_into_job(): void
    {
        $body = '{"urn":"urn:acme:a","trace_id":"t","data":{},"meta":{"id":"m-1","schema_version":1},"attempts":0}';
        $frame = new Frame('MESSAGE', [], $body);

        $captured = null;
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe')->once();
        $stomp->shouldReceive('read')->once()->andReturn($frame);
        $stomp->shouldReceive('send')->once()->with(
            'orders',
            Mockery::on(function (Message $m) use (&$captured): bool {
                $captured = $m;

                return true;
            }),
        );
        $stomp->shouldReceive('ack')->once()->with($frame);

        $this->makeQueue($stomp)->pop('orders')->release();

        $this->assertSame('{"job":"urn:acme:a","trace_id":"t","data":{},"meta":{"id":"m-1","schema_version":1},"attempts":1}', (string) $captured->body);
    }

    /** A body with everything a decode/encode round trip would damage, and a nested `attempts` that is data. */
    private const FRAGILE_BODY = '{"job":"urn:babel:orders:created", "trace_id":"t-1","data":{"o":{},"l":[],"f":1.0,'
        . '"e":1E5,"big":12345678901234567890,"s":"ü\/x\u00e9","attempts":9},"meta":{"id":"m-1","queue":"orders",'
        . '"lang":"php","schema_version":1,"ext":{}},"attempts" : 0,"x_top":{}}';

    public function test_every_republish_writes_the_same_counter_in_the_header_and_the_body(): void
    {
        $frame = new Frame('MESSAGE', ['bq_attempts' => '0'], self::FRAGILE_BODY);

        foreach ([1, 2, 3] as $expected) {
            $sent = $this->release($frame);

            $this->assertSame((string) $expected, $sent['bq_attempts']);
            $this->assertSame(
                str_replace('"attempts" : 0', '"attempts" : ' . $expected, self::FRAGILE_BODY),
                (string) $sent->body,
                'only the top-level counter differs, byte for byte',
            );

            $frame = new Frame('MESSAGE', $sent->getHeaders(), (string) $sent->body);
        }
    }

    public function test_the_broker_delivery_count_reaches_the_body_too(): void
    {
        $sent = $this->release(new Frame('MESSAGE', ['delivery-count' => '4'], self::FRAGILE_BODY));

        $this->assertSame('5', $sent['bq_attempts']);
        $this->assertSame(5, json_decode((string) $sent->body, true)['attempts']);
    }

    public function test_release_adds_the_counter_to_an_envelope_without_one(): void
    {
        $body = '{"job":"urn:acme:a","trace_id":"t","data":{},"meta":{"id":"m-1","schema_version":1}}';

        $sent = $this->release(new Frame('MESSAGE', [], $body));

        $this->assertSame('1', $sent['bq_attempts']);
        $this->assertSame(substr($body, 0, -1) . ',"attempts":1}', (string) $sent->body);
    }

    /**
     * @return array<string, array{string}>
     */
    public static function bodiesThatAreNotRewritten(): array
    {
        $meta = '"meta":{"id":"m-1","schema_version":1}';

        return [
            'not JSON' => ['not-json'],
            'a JSON list' => ['[1,2]'],
            'a standard Laravel job' => ['{"uuid":"u","job":"Illuminate\\Queue\\CallQueuedHandler@call","data":{"command":"x"}}'],
            'a standard Laravel job with attempts' => ['{"job":"Illuminate\\Queue\\CallQueuedHandler@call","data":{},"attempts":0}'],
            'no identity' => ['{"trace_id":"t","data":{},' . $meta . ',"attempts":0}'],
            'list data' => ['{"job":"urn:acme:a","data":[1],' . $meta . ',"attempts":0}'],
            'another schema version' => ['{"job":"urn:acme:a","data":{},"meta":{"id":"m-1","schema_version":2},"attempts":0}'],
            'a poison record' => ['{"job":"urn:acme:a","data":{},' . $meta . ',"attempts":0,"dead_letter":{"reason":"poison"}}'],
            'a wrapped poison record' => ['{"raw":"not-json","dead_letter":{"reason":"poison"}}'],
        ];
    }

    #[DataProvider('bodiesThatAreNotRewritten')]
    public function test_a_body_that_is_not_an_envelope_is_written_back_as_it_is(string $body): void
    {
        $this->assertSame($body, (string) $this->release(new Frame('MESSAGE', [], $body))->body);
        $this->assertSame($body, (string) $this->pushedRaw($body, ['attempts' => 3])->body);
        $this->assertSame($body, (string) $this->pushedRaw($body)->body);
    }

    /**
     * @return array<string, array{string, string}> the body's `attempts` member, the header written for it
     */
    public static function pushedCounters(): array
    {
        return [
            'zero' => [',"attempts":0', '0'],
            'a counter' => [',"attempts":2', '2'],
            'no counter' => ['', '0'],
            'negative' => [',"attempts":-1', '0'],
            'a string' => [',"attempts":"3"', '0'],
            'a fraction' => [',"attempts":1.5', '0'],
        ];
    }

    #[DataProvider('pushedCounters')]
    public function test_push_raw_mirrors_the_body_counter_in_the_header(string $member, string $header): void
    {
        $body = '{"job":"urn:acme:a","trace_id":"t","data":{},"meta":{"id":"m-1","schema_version":1}' . $member . '}';

        $sent = $this->pushedRaw($body);

        $this->assertSame($header, $sent['bq_attempts']);
        $this->assertSame($body, (string) $sent->body);
    }

    public function test_push_raw_writes_the_callers_counter_to_the_header_and_the_body(): void
    {
        $sent = $this->pushedRaw(self::FRAGILE_BODY, ['attempts' => 5]);

        $this->assertSame('5', $sent['bq_attempts']);
        $this->assertSame(str_replace('"attempts" : 0', '"attempts" : 5', self::FRAGILE_BODY), (string) $sent->body);
    }

    /**
     * @return array<string, array{string}> shapes another producer may give `dead_letter`
     */
    public static function deadLetterShapes(): array
    {
        return [
            'an empty object' => ['{}'],
            'an object keyed like a list' => ['{"0":"x"}'],
            'an empty list' => ['[]'],
            'a list' => ['["poison"]'],
            'a string' => ['"poison"'],
            'a number' => ['1'],
            'null' => ['null'],
            'a reason that is an empty object' => ['{"reason":{}}'],
        ];
    }

    #[DataProvider('deadLetterShapes')]
    public function test_any_dead_letter_shape_that_is_not_a_poison_record_is_a_normal_envelope(string $shape): void
    {
        $body = substr(self::FRAGILE_BODY, 0, -1) . ',"dead_letter":' . $shape . '}';
        $expected = static fn (int $attempts): string => str_replace('"attempts" : 0', '"attempts" : ' . $attempts, $body);

        $released = $this->release(new Frame('MESSAGE', [], $body));

        $this->assertSame('1', $released['bq_attempts']);
        $this->assertSame($expected(1), (string) $released->body);

        $pushed = $this->pushedRaw($body, ['attempts' => 5]);

        $this->assertSame('5', $pushed['bq_attempts']);
        $this->assertSame($expected(5), (string) $pushed->body);
        $this->assertSame($body, (string) $this->pushedRaw($body)->body);
    }

    /**
     * @return array<string, array{string}> shapes that leave no supported `meta.schema_version`
     */
    public static function metaShapes(): array
    {
        return [
            'an empty object' => ['{}'],
            'an object keyed like a list' => ['{"0":1}'],
            'an empty list' => ['[]'],
            'a string' => ['"schema_version"'],
            'a number' => ['1'],
            'null' => ['null'],
            'a version that is an empty object' => ['{"schema_version":{}}'],
        ];
    }

    #[DataProvider('metaShapes')]
    public function test_any_other_meta_shape_is_written_back_as_it_is(string $shape): void
    {
        $body = '{"job":"urn:acme:a","trace_id":"t","data":{},"meta":' . $shape . ',"attempts":0}';

        $released = $this->release(new Frame('MESSAGE', [], $body));

        $this->assertSame('1', $released['bq_attempts']);
        $this->assertSame($body, (string) $released->body);
        $this->assertSame($body, (string) $this->pushedRaw($body, ['attempts' => 5])->body);
        $this->assertSame($body, (string) $this->pushedRaw($body)->body);
    }

    /** What a producer put on the message: all of it has to be on the republished copy. */
    private const MESSAGE_HEADERS = [
        'bq_app_id' => 'babelqueue',
        'bq_schema_version' => '1',
        'bq_source_lang' => 'java',
        'correlation-id' => 'trace-1',
        'traceparent' => '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
        'tracestate' => 'vendor=a:b',
        'persistent' => 'true',
        'priority' => '9',
        'expires' => '1900000000000',
        'type' => 'urn:babel:orders:created',
        'reply-to' => '/queue/replies',
        '_AMQ_GROUP_ID' => 'group-1',
        '_AMQ_LVQ_NAME' => 'key-1',
        'x-tenant' => 'acme',
        'x-empty' => '',
        '123' => 'a header named like a number',
    ];

    /** What STOMP and Artemis put on a delivery, and the schedule of an earlier send. */
    private const DELIVERY_HEADERS = [
        'destination' => 'orders',
        'destination-type' => 'ANYCAST',
        'message-id' => '257,263',
        'subscription' => '4300202736002480550',
        'ack' => '257,263',
        'redelivered' => 'true',
        'timestamp' => '1798836139490',
        'content-length' => '7',
        'receipt' => '0c6c740be17a6ed162474e9b39a178be',
        'transaction' => 'tx-1',
        'delivery-count' => '2',
        'JMSXDeliveryCount' => '3',
        'JMSXUserID' => 'someone',
        '_AMQ_VALIDATED_USER' => 'someone',
        '_AMQ_ROUTING_TYPE' => '1',
        '_AMQ_ACTUAL_EXPIRY' => '1798836139490',
        '_AMQ_DUPL_ID' => 'once-only',
        '_AMQ_SCHED_DELIVERY' => '1798836100250',
        '_AMQ_ORIG_ADDRESS' => 'orders',
        '_AMQ_ORIG_QUEUE' => 'orders',
        '__AMQ_CID' => 'ddcd7c85-0623-11f2-81e0-96d2caea03ce',
        'AMQ_SCHEDULED_DELAY' => '700',
        'AMQ_SCHEDULED_PERIOD' => '700',
        'bq_delay' => '700',
        'NATIVE_MESSAGE_ID' => 'ID:9265d98f-1e9b-4e2d-9785-42f25a466ac6:2:1:1-1',
        'JMS_AMQP_HEADER' => 'true',
        'JMS_AMQP_MA_x-opt-jms-msg-type' => '5',
    ];

    /**
     * @return array<string, array{int}>
     */
    public static function releaseDelays(): array
    {
        return ['at once' => [0], 'delayed' => [5]];
    }

    #[DataProvider('releaseDelays')]
    public function test_release_keeps_the_message_headers_and_only_those_over_two_retries(int $delay): void
    {
        $body = EnvelopeCodec::encode(EnvelopeCodec::fromJob(new ArtemisOrderJob(), 'orders'));
        $frame = new Frame('MESSAGE', self::MESSAGE_HEADERS + self::DELIVERY_HEADERS + ['bq_attempts' => '4'], $body);
        $scheduled = $delay > 0 ? ['AMQ_SCHEDULED_DELAY' => (string) ($delay * 1000)] : [];

        foreach ([5, 6] as $attempts) {
            $sent = $this->release($frame, $delay);

            $expected = self::MESSAGE_HEADERS + $scheduled
                + ['content-type' => 'application/json', 'bq_attempts' => (string) $attempts];
            $actual = $sent->getHeaders();
            ksort($expected, SORT_STRING);
            ksort($actual, SORT_STRING);

            $this->assertSame($expected, $actual);

            // The next delivery: the copy as sent, with the headers the broker adds to it.
            $frame = new Frame('MESSAGE', $sent->getHeaders() + self::DELIVERY_HEADERS, (string) $sent->body);
        }
    }

    public function test_release_does_not_add_message_attributes_the_delivery_did_not_have(): void
    {
        $body = EnvelopeCodec::encode(EnvelopeCodec::fromJob(new ArtemisOrderJob(), 'orders'));

        $sent = $this->release(new Frame('MESSAGE', ['correlation-id' => ''], $body));

        $this->assertSame(['content-type' => 'application/json', 'bq_attempts' => '1'], $sent->getHeaders());
    }

    public function test_a_header_value_that_needs_escaping_stays_one_header_on_the_wire(): void
    {
        $value = "a:b\\\r\nbq_schema_version:9\n\nbody";
        $body = EnvelopeCodec::encode(EnvelopeCodec::fromJob(new ArtemisOrderJob(), 'orders'));

        $sent = $this->release(new Frame('MESSAGE', ['bq_schema_version' => '1', 'x-note:1' => $value], $body));
        $this->assertSame($value, $sent['x-note:1']);

        $parser = new Parser();
        $parser->addData((string) $sent);
        $read = $parser->nextFrame();

        $this->assertSame($value, $read['x-note:1']);
        $this->assertSame('1', $read['bq_schema_version']);
        $this->assertSame((string) $sent->body, $read->body);
    }

    public function test_a_rejected_schema_version_is_rejected_again_after_a_release(): void
    {
        config(['babelqueue.handlers' => ['urn:babel:orders:created' => ArtemisRecordingHandler::class]]);
        ArtemisRecordingHandler::$runs = 0;

        // The body passes the gate, the header does not: only the header can keep rejecting it.
        $body = EnvelopeCodec::encode(EnvelopeCodec::fromJob(new ArtemisOrderJob(), 'orders'));
        $frame = new Frame('MESSAGE', ['bq_schema_version' => '2'], $body);

        foreach ([1, 2] as $delivery) {
            $job = $this->pop($frame);

            $this->assertSame(BabelQueueArtemisJob::UNSUPPORTED_SCHEMA_URN_PREFIX . '2', $job->getUrn(), "delivery $delivery");

            $frame = new Frame('MESSAGE', $this->release($frame)->getHeaders(), $body);
        }

        try {
            $this->pop($frame)->fire();
            $this->fail('A rejected message must not be consumed.');
        } catch (InvalidEnvelopeException $e) {
            $this->assertSame(EnvelopeValidator::REASON_UNSUPPORTED_SCHEMA_VERSION, $e->reason());
        }

        $this->assertSame(0, ArtemisRecordingHandler::$runs);
    }

    private function pop(Frame $frame): BabelQueueArtemisJob
    {
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe')->once();
        $stomp->shouldReceive('read')->once()->andReturn($frame);

        $job = $this->makeQueue($stomp)->pop('orders');
        $this->assertInstanceOf(BabelQueueArtemisJob::class, $job);

        return $job;
    }

    /** Release one frame and return the republished message. */
    private function release(Frame $frame, int $delay = 0): Message
    {
        $sent = null;
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe')->once();
        $stomp->shouldReceive('read')->once()->andReturn($frame);
        $stomp->shouldReceive('send')->once()->andReturnUsing(function (string $destination, Message $m) use (&$sent): bool {
            $sent = $m;

            return true;
        });
        $stomp->shouldReceive('ack')->once();

        $this->makeQueue($stomp)->pop('orders')->release($delay);

        return $sent;
    }

    /** @param array<string, mixed> $options */
    private function pushedRaw(string $body, array $options = []): Message
    {
        $sent = null;
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('send')->once()->andReturnUsing(function (string $destination, Message $m) use (&$sent): bool {
            $sent = $m;

            return true;
        });

        $this->makeQueue($stomp)->pushRaw($body, 'orders', $options);

        return $sent;
    }

    public function test_destination_prefix_is_applied(): void
    {
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('send')->once()->with('/queue/orders', Mockery::any());

        $this->makeQueue($stomp, ['destination_prefix' => '/queue/'])->push(new ArtemisOrderJob());
        $this->addToAssertionCount(1);
    }

    public function test_size_is_zero_stomp_has_no_depth_primitive(): void
    {
        $stomp = Mockery::mock(StatefulStomp::class);

        $this->assertSame(0, $this->makeQueue($stomp)->size('orders'));
    }

    public function test_bulk_publishes_polyglot_jobs_as_envelopes(): void
    {
        $bodies = [];
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('send')->twice()->andReturnUsing(function (string $destination, Message $m) use (&$bodies): bool {
            $bodies[] = $m->getBody();

            return true;
        });

        $this->makeQueue($stomp)->bulk([new ArtemisOrderJob(), new ArtemisOrderJob()]);

        $this->assertCount(2, $bodies);

        foreach ($bodies as $body) {
            $this->assertSame('urn:babel:orders:created', json_decode($body, true)['job'], $body);
        }
    }

    public function test_the_laravel_13_inspection_methods_report_nothing(): void
    {
        $queue = $this->makeQueue(Mockery::mock(StatefulStomp::class));

        $this->assertSame(0, $queue->pendingSize('orders'));
        $this->assertSame(0, $queue->delayedSize('orders'));
        $this->assertSame(0, $queue->reservedSize('orders'));
        $this->assertNull($queue->creationTimeOfOldestPendingJob('orders'));
    }

    public function test_later_with_a_standard_job_sets_the_scheduled_delay(): void
    {
        $captured = null;
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('send')->once()->with(
            'orders',
            Mockery::on(function (Message $m) use (&$captured): bool {
                $captured = $m;

                return true;
            }),
        );

        $this->makeQueue($stomp)->later(5, new ArtemisPlainJob());

        $this->assertSame('5000', $captured['AMQ_SCHEDULED_DELAY']);
    }

    public function test_push_raw_with_a_non_json_payload_returns_a_null_id(): void
    {
        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('send')->once();

        $this->assertNull($this->makeQueue($stomp)->pushRaw('not-json', 'orders'));
    }

    public function test_pop_reuses_the_subscription_on_subsequent_reads(): void
    {
        $body = EnvelopeCodec::encode(EnvelopeCodec::fromJob(new ArtemisOrderJob(), 'orders'));

        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe')->once()->with('orders', null, 'client-individual'); // ONCE across both pops
        $stomp->shouldReceive('read')->twice()->andReturn(new Frame('MESSAGE', [], $body));

        $queue = $this->makeQueue($stomp);
        $this->assertInstanceOf(BabelQueueArtemisJob::class, $queue->pop('orders'));
        $this->assertInstanceOf(BabelQueueArtemisJob::class, $queue->pop('orders')); // memoised subscription
    }

    public function test_get_job_id_falls_back_to_the_stomp_message_id_without_a_meta_id(): void
    {
        // A body with no meta.id → getJobId() falls back to the STOMP message-id header.
        $body = '{"job":"urn:babel:x","trace_id":"t","data":{},"meta":{"queue":"orders",'
            . '"lang":"php","schema_version":1},"attempts":0}';

        $stomp = Mockery::mock(StatefulStomp::class);
        $stomp->shouldReceive('subscribe')->once();
        $stomp->shouldReceive('read')->once()->andReturn(new Frame('MESSAGE', ['message-id' => 'stomp-99'], $body));

        $job = $this->makeQueue($stomp)->pop('orders');

        $this->assertSame('stomp-99', $job->getJobId());
    }

    public function test_configure_client_builds_a_configured_stomp_client_without_a_socket(): void
    {
        $connector = new class extends BabelQueueArtemisConnector {
            /** @param array<string,mixed> $config */
            public function expose(array $config): Client
            {
                return $this->configureClient($config);
            }
        };

        $client = $connector->expose([
            'host' => 'broker', 'port' => 61613, 'username' => 'u', 'password' => 'p',
            'vhost' => '/', 'read_timeout' => 2, 'options' => ['ssl' => true],
        ]);

        $this->assertInstanceOf(Client::class, $client);
    }

    public function test_connector_builds_an_artemis_queue_without_opening_a_socket(): void
    {
        $queue = (new BabelQueueArtemisConnector())->connect(['queue' => 'orders', 'host' => '127.0.0.1']);

        $this->assertInstanceOf(BabelQueueArtemisQueue::class, $queue);
        $this->assertSame('orders', $queue->getQueue(null));
    }
}

final class ArtemisOrderJob implements ShouldQueuePolyglot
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

final class ArtemisRecordingHandler
{
    public static int $runs = 0;

    /** @param array<string, mixed> $data */
    public function handle(array $data): void
    {
        self::$runs++;
    }
}

final class ArtemisPlainJob
{
    public function handle(): void
    {
    }
}
