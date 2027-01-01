<?php

declare(strict_types=1);

namespace BabelQueue\Queue;

use BabelQueue\Codec\EnvelopeCodec;
use BabelQueue\Contracts\ShouldQueuePolyglot;
use BabelQueue\Queue\Jobs\BabelQueueArtemisJob;
use BabelQueue\Support\AttemptCounter;
use BabelQueue\Support\EnvelopeBody;
use BabelQueue\Support\SchemaVersionGate;
use Closure;
use Illuminate\Contracts\Queue\Job as JobContract;
use Illuminate\Contracts\Queue\Queue as QueueContract;
use Illuminate\Queue\Queue;
use Illuminate\Support\Str;
use Stomp\StatefulStomp;
use Stomp\Transport\Frame;
use Stomp\Transport\Message;

/**
 * A polyglot-first Apache ActiveMQ **Artemis** queue built directly on the pure-PHP `stomp-php`
 * client — the PHP path to the §7 binding (ADR-0018, §7.8).
 *
 * Produce path: polyglot jobs are sent as the strict { job, trace_id, data, meta } JSON envelope
 * (the STOMP frame body), with the §7 STOMP headers (`content-type`, `correlation-id` = trace_id,
 * and the string `bq_schema_version`/`bq_source_lang`/`bq_attempts`/`bq_app_id`). Artemis bridges
 * STOMP ↔ AMQP 1.0 ↔ JMS on the same address, so Java/.NET/Node/Python/Go consume it natively.
 *
 * Consume path: pop() subscribes once (ack mode `client-individual`) and reads the next frame,
 * wrapping it as a {@see BabelQueueArtemisJob}; delete() ACKs, release() republishes a fresh copy
 * (incremented attempt counter) then ACKs the original (at-least-once). Routing is
 * **body-authoritative**: the dispatcher routes on the envelope `job` URN (§7.8) — a STOMP frame
 * cannot set the `x-opt-jms-type` annotation, but the URN is always in the body.
 *
 * STOMP has no queue-depth primitive, so size() returns 0 (use the broker's management API for
 * depth); the worker drives pop()/delete()/release() as usual.
 */
class BabelQueueArtemisQueue extends Queue implements QueueContract
{
    /**
     * MESSAGE frame headers a republish leaves behind, because they belong to one delivery and not to the message:
     * what STOMP and the broker put there, the broker's counters and validated user, the delay of an earlier schedule,
     * and `_AMQ_DUPL_ID` (a second send with the same value is dropped by the broker as a duplicate).
     */
    private const DELIVERY_HEADERS = [
        'destination', 'destination-type', 'message-id', 'subscription', 'ack', 'redelivered', 'timestamp',
        'content-length', 'receipt', 'transaction', 'delivery-count', 'JMSXDeliveryCount', 'JMSXUserID',
        '_AMQ_VALIDATED_USER', '_AMQ_ROUTING_TYPE', '_AMQ_ACTUAL_EXPIRY', '_AMQ_DUPL_ID', '_AMQ_SCHED_DELIVERY',
        'bq_delay', 'NATIVE_MESSAGE_ID',
    ];

    /** Whole header families of the same kind: connection, dead-letter origin, scheduling, AMQP conversion. */
    private const DELIVERY_HEADER_PREFIXES = ['__AMQ_', '_AMQ_ORIG_', 'AMQ_SCHEDULED_', 'JMS_AMQP_'];

    /** @var Closure(): StatefulStomp */
    protected Closure $connectionFactory;

    protected ?StatefulStomp $stomp = null;

    /** Default (logical) queue name. */
    protected string $default;

    /** Prepended to the queue name to form the STOMP destination (e.g. "/queue/" for Artemis anycast). */
    protected string $destinationPrefix;

    /**
     * Destinations already subscribed on the current connection.
     *
     * @var array<string, true>
     */
    protected array $subscribed = [];

    /**
     * @param  Closure(): StatefulStomp  $connectionFactory
     * @param  array<string, mixed>  $config
     */
    public function __construct(Closure $connectionFactory, array $config)
    {
        $this->connectionFactory = $connectionFactory;
        $this->default = (string) ($config['queue'] ?? 'default');
        $this->dispatchAfterCommit = (bool) ($config['after_commit'] ?? false);
        $this->destinationPrefix = (string) ($config['destination_prefix'] ?? '');
    }

    /**
     * STOMP exposes no queue-depth primitive; depth is a broker-management concern.
     *
     * @param  string|null  $queue
     */
    public function size($queue = null): int
    {
        return 0;
    }

    /**
     * Always 0, like {@see size()}. The four inspection methods are part of the queue contract since Laravel 13.
     *
     * @param  string|null  $queue
     */
    public function pendingSize($queue = null): int
    {
        return 0;
    }

    /**
     * Always 0, like {@see size()}.
     *
     * @param  string|null  $queue
     */
    public function delayedSize($queue = null): int
    {
        return 0;
    }

    /**
     * Always 0, like {@see size()}.
     *
     * @param  string|null  $queue
     */
    public function reservedSize($queue = null): int
    {
        return 0;
    }

    /**
     * Always null: STOMP cannot peek at the oldest message without consuming it.
     *
     * @param  string|null  $queue
     */
    public function creationTimeOfOldestPendingJob($queue = null): ?int
    {
        return null;
    }

    /**
     * Push a new job onto the queue.
     *
     * @param  \BabelQueue\Contracts\ShouldQueuePolyglot|object|string  $job
     * @param  mixed  $data
     * @param  string|null  $queue
     * @return string|null The meta.id of a polyglot job, also when the send waits for the commit (a rolled back
     *                     transaction never publishes it). A standard Laravel payload carries no id: null.
     */
    public function push($job, $data = '', $queue = null)
    {
        if ($job instanceof ShouldQueuePolyglot) {
            return $this->enqueuePolyglot($job, $queue);
        }

        return $this->enqueueUsing(
            $job,
            $this->createPayload($job, $this->getQueue($queue), $data),
            $queue,
            null,
            fn ($payload, $queue) => $this->pushRaw($payload, $queue),
        );
    }

    /**
     * Push a raw, already-encoded payload onto the queue.
     *
     * The `bq_attempts` header and the envelope's `attempts` are written equal (broker-bindings.md §7.2, §7.5): an
     * `attempts` option goes into both, without one the header takes the body's own counter.
     *
     * @param  string  $payload
     * @param  string|null  $queue
     * @param  array<string, mixed>  $options
     * @return string|null
     */
    public function pushRaw($payload, $queue = null, array $options = [])
    {
        $body = (string) $payload;

        if (isset($options['attempts'])) {
            $attempts = AttemptCounter::prior($options['attempts']);
            $body = $this->withAttempts($body, $attempts);
        } else {
            $attempts = $this->bodyAttempts($body);
        }

        $this->send(
            $body,
            $this->getQueue($queue),
            ['content-type' => 'application/json', 'bq_attempts' => (string) $attempts],
            0,
        );

        return $this->extractId($payload);
    }

    /**
     * Push a new job onto the queue after a delay (Artemis native scheduled delivery).
     *
     * @param  \DateTimeInterface|\DateInterval|int  $delay
     * @param  \BabelQueue\Contracts\ShouldQueuePolyglot|object|string  $job
     * @param  mixed  $data
     * @param  string|null  $queue
     * @return string|null
     */
    public function later($delay, $job, $data = '', $queue = null)
    {
        if ($job instanceof ShouldQueuePolyglot) {
            return $this->enqueuePolyglot($job, $queue, $delay);
        }

        return $this->enqueueUsing(
            $job,
            $this->createPayload($job, $this->getQueue($queue), $data),
            $queue,
            $delay,
            function ($payload, $queue, $delay) {
                $this->send(
                    $payload,
                    $this->getQueue($queue),
                    ['content-type' => 'application/json'],
                    $this->secondsUntil($delay) * 1000,
                );

                return $this->extractId($payload);
            },
        );
    }

    /**
     * Pop the next job off of the queue. The §7.7 `bq_schema_version` header is read BEFORE the body
     * is decoded: a version other than the supported one is rejected without decoding (the job then
     * presents the unsupported-schema-version stub, so the dispatcher quarantines or fails it).
     *
     * @param  string|null  $queue
     */
    public function pop($queue = null): ?JobContract
    {
        $queue = $this->getQueue($queue);
        $this->subscribe($queue);

        $frame = $this->stomp()->read();

        if (! $frame instanceof Frame) {
            return null;
        }

        return new BabelQueueArtemisJob(
            $this->container,
            $this,
            $frame,
            $this->connectionName,
            $queue,
            SchemaVersionGate::rejected($frame['bq_schema_version'] ?? null),
        );
    }

    /**
     * ACK a delivery (the job's delete()).
     */
    public function ackFrame(Frame $frame): void
    {
        $this->stomp()->ack($frame);
    }

    /**
     * Republish a released message with an incremented attempt counter (and an optional Artemis scheduled delay).
     * The message keeps its own headers — the §7.3 `bq_*` properties, the trace headers, `correlation-id`, message
     * attributes such as `priority` and `persistent`, and whatever the producer added — so the next delivery is read
     * like this one. Used by the job's release() so retry semantics live in one place; the caller ACKs the original
     * delivery afterwards (at-least-once).
     */
    public function republish(Frame $frame, string $queue, int $attempts, int $delaySeconds): void
    {
        $headers = $this->messageHeaders($frame);
        $headers['content-type'] = 'application/json';
        $headers['bq_attempts'] = (string) $attempts;

        if (($headers['correlation-id'] ?? null) === '') {
            unset($headers['correlation-id']);
        }

        $body = $this->withAttempts(EnvelopeBody::normalize((string) $frame->body), $attempts);

        $this->send($body, $queue, $headers, $delaySeconds * 1000);
    }

    /**
     * Resolve the logical queue name, falling back to the connection default.
     *
     * @param  string|null  $queue
     */
    public function getQueue($queue): string
    {
        return $queue ?: $this->default;
    }

    /**
     * Build and send the strict polyglot envelope for a job, after the commit when the job or the connection
     * asks for `after_commit`.
     *
     * @param  string|null  $queue
     * @param  \DateTimeInterface|\DateInterval|int|null  $delay
     * @return string The sent message id (meta.id).
     */
    protected function enqueuePolyglot(ShouldQueuePolyglot $job, $queue, $delay = null): string
    {
        $resolved = $this->getQueue($queue);
        $payload = EnvelopeCodec::fromJob($job, $resolved);

        $headers = [
            'content-type' => 'application/json',
            'bq_app_id' => 'babelqueue',
            'bq_schema_version' => (string) EnvelopeCodec::SCHEMA_VERSION,
            'bq_source_lang' => (string) EnvelopeCodec::SOURCE_LANG,
            'bq_attempts' => (string) $payload['attempts'],
        ];

        if ($payload['trace_id'] !== '') {
            // STOMP "correlation-id" ↔ AMQP correlation-id (native), so a consumer correlates
            // without decoding the body; it survives the STOMP↔AMQP↔JMS bridge.
            $headers['correlation-id'] = (string) $payload['trace_id'];
        }

        $id = $payload['meta']['id'];

        $this->enqueueUsing(
            $job,
            EnvelopeCodec::encode($payload),
            $queue,
            $delay,
            function ($body, $queue, $delay) use ($headers, $id) {
                $delayMs = $delay === null ? 0 : $this->secondsUntil($delay) * 1000;
                $this->send($body, $this->getQueue($queue), $headers, $delayMs);

                return $id;
            },
        );

        return $id;
    }

    /**
     * The envelope with its `attempts` set to $attempts. Any other body is returned as it is: one that does not decode
     * or has no identity, a poison record, another schema version, a standard Laravel payload (it has no `meta`).
     */
    private function withAttempts(string $body, int $attempts): string
    {
        $envelope = EnvelopeCodec::decode($body, static function (): void {});

        // Any producer may give these any JSON shape, and the codec hands some objects over as stdClass (`{}`).
        $meta = $envelope['meta'] ?? null;
        $deadLetter = $envelope['dead_letter'] ?? null;

        if (! is_array($meta) || ($meta['schema_version'] ?? null) !== EnvelopeCodec::SCHEMA_VERSION
            || (is_array($deadLetter) && ($deadLetter['reason'] ?? null) === 'poison')) {
            return $body;
        }

        return EnvelopeBody::withAttempts($body, $attempts);
    }

    /**
     * The frame's headers without those of the delivery itself. Names and values are as STOMP decoded them; the
     * client escapes both again on send. A header without a value (no colon on the wire) is not a string: left out.
     *
     * @return array<array-key, string>
     */
    private function messageHeaders(Frame $frame): array
    {
        return array_filter(
            $frame->getHeaders(),
            static fn ($value, $name): bool => is_string($value)
                && ! in_array((string) $name, self::DELIVERY_HEADERS, true)
                && ! Str::startsWith((string) $name, self::DELIVERY_HEADER_PREFIXES),
            ARRAY_FILTER_USE_BOTH,
        );
    }

    /**
     * The body's top-level `attempts` when it is a non-negative integer, else 0.
     */
    private function bodyAttempts(string $body): int
    {
        $decoded = json_decode($body, true);
        $attempts = is_array($decoded) ? ($decoded['attempts'] ?? null) : null;

        return is_int($attempts) && $attempts >= 0 ? $attempts : 0;
    }

    /**
     * Low-level send: subscribe-agnostic SEND to the queue's destination, with the Artemis native
     * scheduled-delay header when a delay is requested.
     *
     * @param  array<array-key, string>  $headers
     */
    protected function send(string $body, string $queue, array $headers, int $delayMs): void
    {
        if ($delayMs > 0) {
            // Artemis honours scheduled delivery natively via this header (ms).
            $headers['AMQ_SCHEDULED_DELAY'] = (string) $delayMs;
        }

        $this->stomp()->send($this->destination($queue), new Message($body, $headers));
    }

    /**
     * Idempotently subscribe to a queue's destination with manual (client-individual) ack.
     */
    protected function subscribe(string $queue): void
    {
        if (isset($this->subscribed[$queue])) {
            return;
        }

        $this->stomp()->subscribe($this->destination($queue), null, 'client-individual');
        $this->subscribed[$queue] = true;
    }

    /**
     * The STOMP destination for a logical queue (prefix + name).
     */
    protected function destination(string $queue): string
    {
        return $this->destinationPrefix . $queue;
    }

    /**
     * Best-effort extraction of a message id from an encoded payload.
     */
    protected function extractId(string $payload): ?string
    {
        $decoded = json_decode($payload, true);

        if (! is_array($decoded)) {
            return null;
        }

        $id = $decoded['meta']['id'] ?? $decoded['id'] ?? null;

        return is_string($id) ? $id : null;
    }

    /** Lazily resolve a live STOMP client, rebuilding it (and its subscriptions) if it dropped. */
    protected function stomp(): StatefulStomp
    {
        if (! $this->stomp instanceof StatefulStomp) {
            $this->stomp = ($this->connectionFactory)();
            $this->subscribed = [];
        }

        return $this->stomp;
    }
}
