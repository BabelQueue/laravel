<?php

declare(strict_types=1);

namespace BabelQueue\Queue\Failed;

use Illuminate\Database\UniqueConstraintViolationException;
use Illuminate\Queue\Failed\DatabaseUuidFailedJobProvider;
use Illuminate\Support\Facades\Date;
use Illuminate\Support\Str;
use Throwable;

/**
 * The `database-uuids` failed-job provider (the Laravel 11/12 default `queue.failed.driver`), taught to record a
 * BabelQueue body.
 *
 * Laravel's own provider reads the row's `uuid` from `json_decode($payload, true)['uuid']`. A standard Laravel job
 * payload carries that key; a BabelQueue envelope never does, and it must not: the wire envelope is frozen and
 * `uuid` is not one of its keys (GR-1, GR-5). With the stock provider a failed polyglot message (a throwing handler,
 * a version-gated or poison body with the DLQ disabled, ADR-0037 decision 4) raised `Undefined array key "uuid"` from
 * the worker's `JobFailed` listener after the job had already been deleted, so the message vanished.
 *
 * This provider fills the gap on the failer path only: the `uuid` is taken from the body when it has one (a standard
 * Laravel job, untouched), else from `meta.id` when that is a valid UUID that no row uses yet, else it is a fresh
 * UUID. The `payload` column keeps the original body bytes and nothing is added to the envelope. Pushing it back is
 * the job of {@see \BabelQueue\Console\BabelQueueRetryCommand}: Laravel's own `queue:retry` re-encodes the payload
 * with `json_decode`/`json_encode`, which turns an empty `data` object into `[]`.
 */
final class BabelQueueUuidFailedJobProvider extends DatabaseUuidFailedJobProvider
{
    /**
     * @param  string  $connection
     * @param  string  $queue
     * @param  string  $payload
     * @param  Throwable  $exception
     * @return string|null
     */
    public function log($connection, $queue, $payload, $exception)
    {
        $decoded = json_decode($payload, true);

        if (is_array($decoded) && is_string($decoded['uuid'] ?? null) && isset($decoded['displayName'])) {
            // A standard Laravel job payload (it carries `displayName` next to its `uuid`): Laravel's own
            // behaviour, unchanged (GR-6). A foreign envelope with a stray `uuid` key takes the path below.
            return parent::log($connection, $queue, $payload, $exception);
        }

        $uuid = $this->uuidFor(is_array($decoded) ? $decoded : []);

        try {
            $this->insertRow($uuid, $connection, $queue, $payload, $exception);
        } catch (UniqueConstraintViolationException) {
            // Another worker recorded the same `meta.id` between the existence check and the insert (a redelivered
            // message failing twice at once): the row must still be written, under a fresh uuid.
            $uuid = (string) Str::uuid();
            $this->insertRow($uuid, $connection, $queue, $payload, $exception);
        }

        return $uuid;
    }

    private function insertRow(string $uuid, string $connection, string $queue, string $payload, Throwable $exception): void
    {
        $this->getTable()->insert([
            'uuid' => $uuid,
            'connection' => $connection,
            'queue' => $queue,
            'payload' => $payload,
            'exception' => (string) mb_convert_encoding((string) $exception, 'UTF-8'),
            'failed_at' => Date::now(),
        ]);
    }

    /**
     * `meta.id` when it is a valid UUID not used by another failed row (a producer may redeliver the same id and
     * both deliveries can fail; `uuid` is unique), else a new UUID.
     *
     * @param  array<array-key, mixed>  $envelope
     */
    private function uuidFor(array $envelope): string
    {
        $meta = $envelope['meta'] ?? null;
        $id = is_array($meta) ? ($meta['id'] ?? null) : null;

        if (is_string($id) && Str::isUuid($id) && ! $this->getTable()->where('uuid', $id)->exists()) {
            return $id;
        }

        return (string) Str::uuid();
    }
}
