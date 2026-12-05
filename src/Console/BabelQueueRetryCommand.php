<?php

declare(strict_types=1);

namespace BabelQueue\Console;

use BabelQueue\Queue\BabelQueueRedisQueue;
use Illuminate\Queue\Console\RetryCommand;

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

        $this->laravel['queue']->connection($job->connection)->pushRaw(
            BabelQueueRedisQueue::bodyWithAttemptsReset((string) $job->payload),
            $job->queue,
        );
    }

    private function isBabelQueueConnection(string $connection): bool
    {
        $driver = $this->laravel['config']->get('queue.connections.' . $connection . '.driver');

        return is_string($driver) && str_starts_with($driver, 'babelqueue-');
    }
}
