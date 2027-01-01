<?php

declare(strict_types=1);

namespace BabelQueue\Console;

use BabelQueue\Queue\BabelQueueRedisQueue;
use BabelQueue\Queue\BabelQueueSqsQueue;
use Illuminate\Contracts\Queue\Queue;
use Illuminate\Queue\Console\RetryCommand;
use Illuminate\Queue\SqsQueue;
use Illuminate\Support\Str;

/**
 * `queue:retry` that puts a failed BabelQueue message back byte for byte.
 *
 * Laravel's command re-encodes the stored payload (`json_decode(..., true)` then `json_encode`), which turns an
 * empty `data` object into `[]` (also `{"opts":{}}` into `{"opts":[]}`), escapes unicode and slashes, and pushes a
 * non-JSON body back as `null`. For a polyglot message that is a different envelope (GR-3, conformance
 * `empty-data`). For a failed job that came from a `babelqueue-*` connection this command pushes the stored body
 * back untouched, except that a numeric top-level `attempts` is set to 0 (the envelope carries no `retryUntil`, so
 * nothing else is refreshed). Failed jobs of every other connection, standard Laravel jobs included, go through
 * Laravel's own `retryJob()` unchanged (GR-6).
 *
 * An SQS FIFO queue also needs `MessageGroupId` and `MessageDeduplicationId` on the way back: see
 * {@see self::fifoOptions()}.
 */
final class BabelQueueRetryCommand extends RetryCommand
{
    /**
     * @param  \stdClass  $job
     * @return void
     */
    protected function retryJob($job)
    {
        if (! $this->isBabelQueueConnection((string) $job->connection)) {
            parent::retryJob($job);

            return;
        }

        $queue = $this->laravel['queue']->connection($job->connection);

        $queue->pushRaw(
            BabelQueueRedisQueue::bodyWithAttemptsReset((string) $job->payload),
            $job->queue,
            $this->fifoOptions($queue, $job),
        );
    }

    /**
     * The send options of a retry onto an SQS FIFO queue; none for any other destination.
     *
     * Every body is grouped by its `meta.queue`, else the queue name (a standard Laravel job has no `meta`), and gets
     * a new deduplication id on every retry. It must not be `meta.id`: within the 5-minute window SQS would accept the
     * send without delivering it, and the command would then forget the `failed_jobs` row, losing the message.
     *
     * Laravel's `getQueueableOptions()` is deliberately not called, for any body: it unserializes `data.command`, and
     * a `babelqueue-sqs` consumer never unserializes, so whoever can write to the queue would gain an object injection
     * through a retry.
     *
     * @param  \stdClass  $job
     * @return array<string, mixed>
     */
    private function fifoOptions(Queue $queue, $job): array
    {
        if (! $queue instanceof SqsQueue || ! str_ends_with($queue->getQueue($job->queue), '.fifo')) {
            return [];
        }

        $payload = json_decode((string) $job->payload, true);

        $group = $payload['meta']['queue'] ?? null;
        $group = is_string($group) ? BabelQueueSqsQueue::queueName($group) : '';

        return [
            'MessageGroupId' => BabelQueueSqsQueue::isFifoIdentifier($group)
                ? $group
                : BabelQueueSqsQueue::queueName($queue->getQueue($job->queue)),
            'MessageDeduplicationId' => (string) Str::uuid(),
        ];
    }

    private function isBabelQueueConnection(string $connection): bool
    {
        $driver = $this->laravel['config']->get('queue.connections.' . $connection . '.driver');

        return is_string($driver) && str_starts_with($driver, 'babelqueue-');
    }
}
