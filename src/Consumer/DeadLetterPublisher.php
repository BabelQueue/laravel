<?php

declare(strict_types=1);

namespace BabelQueue\Consumer;

use BabelQueue\Codec\EnvelopeCodec;
use BabelQueue\Contracts\PolyglotMessage;
use BabelQueue\DeadLetter\DeadLetter;
use BabelQueue\Queue\BabelQueueSqsQueue;
use Illuminate\Contracts\Queue\Factory as QueueFactory;
use Illuminate\Queue\Jobs\SqsJob;
use Illuminate\Queue\SqsQueue;
use JsonException;
use Throwable;

/**
 * Routes a failed/undeliverable message to a cross-language dead-letter queue.
 *
 * The DLQ is just another broker queue holding canonical envelopes, so any SDK
 * (PHP, Go, Python, ...) can consume and inspect it. The original envelope is
 * preserved verbatim — same trace_id, same meta.id — and an additive, OPTIONAL
 * top-level "dead_letter" block is attached describing why it failed. Because the
 * field is additive and optional, the envelope stays at schema_version 1
 * (normal consumers ignore it; see https://babelqueue.com).
 *
 * This is opt-in: when disabled (the default) every call is a no-op, so a worker
 * with no DLQ configured behaves exactly as before.
 */
final class DeadLetterPublisher
{
    /**
     * @param  array<string, mixed>  $config  The "dead_letter" config block:
     *   enabled (bool), connection (?string), queue (?string), suffix (?string). A null / absent suffix
     *   is the driver default: "-dlq" on an Amazon SQS connection (`babelqueue-sqs` or the stock `sqs`, ADR-0037 decision 7), ".dlq" elsewhere.
     */
    public function __construct(
        private QueueFactory $queue,
        private array $config = [],
    ) {
    }

    public function enabled(): bool
    {
        return (bool) ($this->config['enabled'] ?? false);
    }

    /**
     * Publish a copy of the message onto the dead-letter queue, annotated with a
     * "dead_letter" block. Writes nothing when DLQ is disabled.
     *
     * With the DLQ disabled a `failed` message is not lost: the worker records it in `failed_jobs` (the Laravel
     * exception, ADR-0037 decision 4), so that call stays silent. An `unknown_urn` message handed to a disabled
     * publisher is one its caller is about to delete (the `dead_letter` strategy), so the call writes the ADR-0044
     * terminal-drop warning (`reason: dead_letter_disabled`) instead of being a silent no-op. A `poison` message gets
     * the same record only from an outside caller: this package's own poison callers check `enabled()` first.
     *
     * @param  string  $reason  Machine-readable cause: failed | unknown_urn | poison.
     *
     * @throws DeadLetterWriteFailed When the write to the dead-letter queue fails.
     */
    public function publish(PolyglotMessage $message, string $reason, ?Throwable $e = null): void
    {
        if (! $this->enabled()) {
            if ($reason !== 'failed') {
                TerminalDropLog::record(
                    $message,
                    TerminalDropLog::DEAD_LETTER_DISABLED,
                    sprintf('a %s message was to be dead-lettered but the dead-letter queue is disabled', $reason),
                );
            }

            return;
        }

        $rawBody = $message->getRawBody();
        $queue = (string) $message->getQueue();

        // An SQS job's queue is its URL: the record names the queue (`.fifo` kept), as every other driver's does.
        if ($message instanceof SqsJob) {
            $queue = BabelQueueSqsQueue::queueName($queue);
        }

        // A poison copy (reason `poison`, which the reserve script flags even for a body PHP can decode, e.g. 1e400)
        // is written byte-for-byte by PoisonCopy (it cannot fail on the body: invalid UTF-8,
        // 1e400, ...), like php-sdk's Consume\DeadLetterPublisher; encode() would reshape a rejected list
        // "data" into an object or refuse a forbidden key.
        $body = $reason === 'poison' || $this->isPoison($rawBody)
            ? PoisonCopy::annotate($rawBody, $reason, $e, $queue, $message->attempts(), EnvelopeCodec::SOURCE_LANG)
            : $this->annotatedEnvelope($message, $rawBody, $reason, $e, $queue);

        $target = null;

        try {
            $connection = $this->config['connection'] ?? $message->getConnectionName();

            $destination = $this->queue->connection($connection);
            $target = $this->target($message, $destination instanceof SqsQueue);

            $destination->pushRaw($body, $target, $destination instanceof SqsQueue && str_ends_with($target, '.fifo')
                ? $this->fifoOptions($message, $queue, $rawBody)
                : []);
        } catch (Throwable $writeError) {
            // A failed write is its own failure type: the Redis consume job leaves the reservation in
            // `:reserved` for it instead of releasing the message (ADR-0036 decision 7).
            throw DeadLetterWriteFailed::forQueue($target ?? $this->target($message, false), $reason, $writeError);
        }
    }

    /**
     * Resolve the dead-letter queue name: an explicit configured queue, else the original queue with the
     * configured suffix. An unset suffix is the default of the destination: ".dlq", except on Amazon SQS, whose
     * queue names cannot hold a dot, where it is "-dlq" (ADR-0037 decision 7). On SQS a FIFO queue keeps `.fifo`
     * last (`orders.fifo` -> `orders-dlq.fifo`); the original queue may be a name or a queue URL, the suffix is
     * appended to its last segment either way.
     */
    private function target(PolyglotMessage $message, bool $sqs): string
    {
        if (! empty($this->config['queue'])) {
            return (string) $this->config['queue'];
        }

        $queue = (string) $message->getQueue();
        $suffix = $this->config['suffix'] ?? null;
        $suffix = $suffix === null ? ($sqs ? '-dlq' : '.dlq') : (string) $suffix;

        if ($sqs && str_ends_with($queue, '.fifo')) {
            return substr($queue, 0, -strlen('.fifo')) . $suffix . '.fifo';
        }

        return $queue . $suffix;
    }

    /**
     * The fields an SQS FIFO dead-letter queue requires (§3.3), grouped by the source queue's name.
     *
     * The deduplication id is the SQS `MessageId` of the source delivery (§3.5): writing one delivery twice (a crash
     * between this write and the delete) leaves one copy, while a message put back on the source queue is a new
     * delivery, whose copy SQS would silently drop within 5 minutes if it were deduplicated on `meta.id`. A source
     * that is not SQS has no such id and uses `meta.id`. With neither in a form SQS takes (the body does not decode,
     * or another producer wrote an unusable id) it is the sha256 of the body's bytes.
     *
     * @return array{MessageGroupId: string, MessageDeduplicationId: string}
     */
    private function fifoOptions(PolyglotMessage $message, string $sourceQueue, string $rawBody): array
    {
        $id = $message instanceof SqsJob ? (string) ($message->getSqsJob()['MessageId'] ?? '') : '';

        if (! BabelQueueSqsQueue::isFifoIdentifier($id)) {
            $metaId = EnvelopeCodec::decode($rawBody, static function (): void {})['meta']['id'] ?? null;
            $id = is_scalar($metaId) ? (string) $metaId : '';
        }

        return [
            'MessageGroupId' => BabelQueueSqsQueue::queueName($sourceQueue),
            'MessageDeduplicationId' => BabelQueueSqsQueue::isFifoIdentifier($id) ? $id : hash('sha256', $rawBody),
        ];
    }

    /**
     * The readable envelope re-encoded with its `dead_letter` block. A body PHP decodes but cannot encode again (a
     * number such as `1e400` reads as infinity) gets the block spliced into its own bytes instead ({@see PoisonCopy}).
     */
    private function annotatedEnvelope(PolyglotMessage $message, string $rawBody, string $reason, ?Throwable $e, string $queue): string
    {
        try {
            return EnvelopeCodec::encode(DeadLetter::annotate(
                EnvelopeCodec::decode($rawBody),
                $reason,
                $e,
                $queue,
                $message->attempts(),
                EnvelopeCodec::SOURCE_LANG,
            ));
        } catch (JsonException) {
            return PoisonCopy::annotate($rawBody, $reason, $e, $queue, $message->attempts(), EnvelopeCodec::SOURCE_LANG);
        }
    }

    /**
     * Whether the body is poison: the codec decodes it to the empty envelope (e.g. malformed JSON or a
     * list `data`). Such a body is dead-lettered as-is ({@see PoisonCopy}); a readable envelope is re-encoded.
     */
    private function isPoison(string $rawBody): bool
    {
        return EnvelopeCodec::decode($rawBody, static function (): void {}) === [];
    }
}
