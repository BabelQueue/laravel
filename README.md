# BabelQueue for Laravel

[![CI](https://github.com/babelqueue/laravel/actions/workflows/ci.yml/badge.svg)](https://github.com/babelqueue/laravel/actions/workflows/ci.yml)
[![Packagist](https://img.shields.io/packagist/v/babelqueue/laravel.svg)](https://packagist.org/packages/babelqueue/laravel)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

BabelQueue is an open-source, broker-agnostic message standard and SDK family that lets PHP (Laravel, Symfony), Python, Go, Node.js, Java and .NET services, plus Rust in a 0.x preview, exchange queue jobs over one strict, versioned JSON envelope on brokers you already run, such as Redis, RabbitMQ or Kafka, with no PHP `serialize()` on the wire. Documentation: [babelqueue.com](https://babelqueue.com).

> **Polyglot Queues, Simplified.** A drop-in Laravel queue driver that produces a
> strict, language-agnostic JSON envelope — so Go, Python, Java, .NET and Node.js
> services can consume your jobs without PHP's `serialize()`.

Laravel's native queue serialises jobs with PHP `serialize()`, producing an
object graph only PHP can read. BabelQueue replaces just the **serialization
layer** with a frozen JSON envelope and **URN-based routing**, over the broker you
already run (Redis or RabbitMQ). No sidecar, no proxy, no broker plugin.

This is the PHP/Laravel SDK. The full cross-language standard and the canonical
wire contract are documented at **[babelqueue.com](https://babelqueue.com)**.

---

## Requirements

- PHP `^8.3`
- Laravel `^11.52 | ^12.57 | ^13.6`
- Redis **or** RabbitMQ

## Installation

```bash
composer require babelqueue/laravel
php artisan vendor:publish --tag=babelqueue-config
```

Add a polyglot connection to `config/queue.php`:

```php
'connections' => [
    'bq-redis' => [
        'driver'      => 'babelqueue-redis',
        'connection'  => 'default',   // an illuminate/redis connection
        'queue'       => 'default',
        'retry_after' => 90,
    ],

    // RabbitMQ alternative
    'bq-rabbit' => [
        'driver'        => 'babelqueue-rabbitmq',
        'host'          => env('RABBITMQ_HOST', '127.0.0.1'),
        'port'          => env('RABBITMQ_PORT', 5672),
        'user'          => env('RABBITMQ_USER', 'guest'),
        'password'      => env('RABBITMQ_PASSWORD', 'guest'),
        'vhost'         => env('RABBITMQ_VHOST', '/'),
        'queue'         => 'default',
        'exchange'      => '',
        'exchange_type' => 'direct',
    ],

    // Apache ActiveMQ Artemis over STOMP (the §7 path; requires stomp-php/stomp-php).
    // Consumes messages produced by the Java (JMS) / .NET / Node / Python / Go Artemis
    // SDKs — Artemis bridges STOMP ↔ AMQP 1.0 ↔ JMS on the same address.
    'bq-artemis' => [
        'driver'             => 'babelqueue-artemis',
        'host'               => env('ARTEMIS_HOST', '127.0.0.1'),
        'port'               => env('ARTEMIS_STOMP_PORT', 61613),
        'username'           => env('ARTEMIS_USER', 'artemis'),
        'password'           => env('ARTEMIS_PASSWORD', 'artemis'),
        'queue'              => 'default',
        'destination_prefix' => '',   // e.g. '/queue/' if your Artemis needs the anycast prefix
        'read_timeout'       => 1,    // seconds a pop() waits before returning empty
    ],
],
```

## The wire envelope

Every message is encoded as this frozen, `schema_version: 1` envelope
(full spec at [babelqueue.com](https://babelqueue.com)):

```json
{
  "job": "urn:babel:orders:created",
  "trace_id": "7b3f9c2a-e41d-4f88-9b2a-1c0d5e6f7a8b",
  "data": { "order_id": 1042, "amount": 99.90 },
  "meta": { "id": "…", "queue": "default", "lang": "php", "schema_version": 1, "created_at": 1749132727000 },
  "attempts": 0
}
```

- **`job`** — the message URN, never a class name. Convention: `urn:babel:<context>:<event>`.
- **`trace_id`** — cross-service correlation id, preserved across every hop.
- **`data`** — your pure-JSON payload.

## Producing messages

**Typed job (primary):**

```php
use BabelQueue\Contracts\ShouldQueuePolyglot;

final class CreateOrder implements ShouldQueuePolyglot
{
    public function __construct(private int $orderId, private float $amount) {}

    public function getBabelUrn(): string
    {
        return 'urn:babel:orders:created';
    }

    public function toPayload(): array
    {
        return ['order_id' => $this->orderId, 'amount' => $this->amount];
    }
}

CreateOrder::dispatch(1042, 99.90)->onConnection('bq-redis');
```

**Facade (sugar):**

```php
use BabelQueue\Facades\BabelQueue;

BabelQueue::publish('urn:babel:orders:created', ['order_id' => 1042, 'amount' => 99.90]);
```

Continuing a trace from a handler? Implement `BabelQueue\Contracts\HasTraceId` on
the downstream job (or pass the `traceId` argument) and the inbound `trace_id`
is forwarded instead of a new one being minted.

### Dispatching after a database transaction commits

All four drivers honour Laravel's `after_commit` connection setting, `ShouldQueueAfterCommit` and the job's
`afterCommit` property (`->afterCommit()` / `->beforeCommit()`), for `push` and for delayed dispatch:

```php
'bq-rabbit' => [
    'driver'       => 'babelqueue-rabbitmq',
    // ...
    'after_commit' => true,
],
```

Inside a transaction the message is sent when the outermost transaction commits, and not at all if it is rolled back.

- The envelope is built when you dispatch, so `meta.id`, `trace_id` and `created_at` are those of that moment.
- `push()`, `later()` and `BabelQueue::publish()` return the `meta.id` of a polyglot job at once, before anything is
  sent. If the transaction is rolled back, no message with that id ever exists, so do not treat the id as proof of
  delivery.
- A delay the broker cannot honour (for a polyglot job, more than 900 seconds on SQS or any per-message delay on SQS
  FIFO; for any job, a delay on a RabbitMQ exchange that is not `x-delayed-message`) is rejected by the dispatch call itself, not at the commit.
- Dead-letter copies are sent immediately.

### SQS FIFO queues

On a queue whose name ends in `.fifo`, `babelqueue-sqs` sends a polyglot job with the two fields SQS FIFO uses, under
the rules of Laravel's own SQS driver:

| Field | Taken from | Otherwise |
| --- | --- | --- |
| `MessageGroupId` | the job's `messageGroup` property (`onGroup()` where your Laravel version has it) or method | the envelope's `meta.queue` (the queue name, if you passed a queue URL) |
| `MessageDeduplicationId` | the job's `deduplicator`, or its `deduplicationId($payload, $queue)` method | the envelope's `meta.id` |

If your deduplicator or method returns an empty value, no deduplication id is sent and the queue's content-based
deduplication (which you must enable) applies. A FIFO queue accepts no per-message delay.

- `pushRaw()` adds neither field; pass them in its `$options`.
- A dead-letter copy on a `.fifo` queue is grouped by the source queue's name and deduplicated on the SQS `MessageId`
  of the failed delivery (on `meta.id` when the message did not come from SQS, and on the sha256 of the body when there
  is no usable id).
- `queue:retry` groups a message by `meta.queue` (by the queue name when the body has none, as a standard Laravel job)
  and gives it a new deduplication id each time: with `meta.id` SQS would drop a retry made within 5 minutes. It never
  unserializes the stored body, so a job's own `messageGroup`, `deduplicator` and `deduplicationId()` are not applied
  on retry.

## Consuming messages

Map URNs to handlers in `config/babelqueue.php`:

```php
'handlers' => [
    'urn:babel:orders:created' => \App\Consumers\OnOrderCreated::class,
],
```

```php
final class OnOrderCreated
{
    // $data, $meta, $traceId and $message are injected by name.
    public function handle(array $data, array $meta, string $traceId): void
    {
        logger()->info('order created', ['id' => $data['order_id'], 'trace' => $traceId]);
    }

    // Optional: called once when retries are exhausted.
    public function failed(array $data, ?\Throwable $e): void
    {
        report($e);
    }
}
```

Run a worker against the polyglot connection like any other:

```bash
php artisan queue:work bq-redis
```

`--tries=N` runs a handler at most N times on every `babelqueue-*` connection, and `attempts()` counts the current
delivery, so it is `1` on the first one. The `attempts` counter on the wire keeps its own meaning: attempts made before
the delivery.

### Unknown URNs

`config/babelqueue.php` → `on_unknown_urn`: `fail` (default) · `delete` ·
`release` · `dead_letter`.

`on_unknown_urn` applies to messages whose URN has no mapped handler and that pass
the schema-version check (a body that is not JSON, and so has an empty `job`, also
lands here). The `meta.schema_version` check runs **before** URN routing and is
independent of this setting: an envelope whose `meta.schema_version` is absent or
not `1` is never handed to a handler and never reaches `on_unknown_urn` — even
with `delete`, `release` or `dead_letter`. With the dead-letter queue enabled it
is published to the configured DLQ (default `<queue>.dlq`; `<queue>-dlq` on SQS) with reason `poison` and acked; otherwise an
`InvalidEnvelopeException` (`unsupported_schema_version`) is thrown so the
worker's retry / `failed_jobs` path records it.

> **Shared queues.** A queue that also carries traffic this service does not
> own (for example a stock Laravel job pushed onto a `babelqueue-*` connection,
> or another team's `schema_version: 2` messages) can no longer be silenced with
> `on_unknown_urn: delete`: such messages used to be dropped silently and now
> surface as `poison` DLQ entries or as failed jobs. Give this service its own
> queue or connection instead. (Before this change they were deleted without a
> trace.)

### SQS: `bq-schema-version` message attribute

The `babelqueue-sqs` driver requests the message attributes on every receive
(`MessageAttributeNames = ['All']`) and checks `bq-schema-version` **before**
the body is decoded (broker-bindings §3.5 / §3.7). A missing or blank attribute
(empty or ASCII whitespace only) falls through to the normal path, where
`meta.schema_version` is checked as above. Any other value that is not exactly
`1` is never decoded and never reaches a handler: it takes the same
`poison` DLQ / `InvalidEnvelopeException` route as an unsupported
`meta.schema_version`.

### Dead-letter queue (cross-language)

Enable in `config/babelqueue.php`:

```php
'dead_letter' => [
    'enabled' => true,
    // 'suffix' => null (default): failures from "orders" go to "orders.dlq",
    // or to "orders-dlq" when the DLQ connection is Amazon SQS.
],
```

On Amazon SQS a queue name cannot contain a dot, so when the DLQ connection is an Amazon SQS one (`babelqueue-sqs`, or
the stock `sqs` connection named in `dead_letter.connection`) the DLQ defaults to `<queue>-dlq`
(FIFO: `<queue>-dlq.fifo`; ADR-0037 decision 7): create that queue. Every other driver keeps `<queue>.dlq`. An explicit
`'queue'` or `'suffix'` in the `dead_letter` block always wins (on a FIFO queue the suffix goes before `.fifo`:
`orders.fifo` + `'_dead'` is `orders_dead.fifo`); a published config that still carries `'suffix' => '.dlq'` keeps
`.dlq`, so set `'suffix' => null` (the new default) or `'-dlq'` on SQS.

Permanently-failed (and, with `on_unknown_urn => 'dead_letter'`, unroutable)
messages are republished to the DLQ as the **same** envelope plus an additive
`dead_letter` block (`reason`, `error`, `failed_at`, `original_queue`,
`attempts`, `lang`). `original_queue` is the queue's name, on SQS too (`orders`, `orders.fifo`), not its URL. Because
the DLQ is an ordinary queue, any SDK can triage it.

**With the DLQ disabled** (ADR-0044) an exhausted job and an unknown URN under `fail` go to `failed_jobs`, as before
(Laravel's own mechanism owns the terminal decision). `on_unknown_urn => 'dead_letter'` never writes a record while the
DLQ is off: the message is deleted as a **terminal drop** and one warning is logged through the application logger
(`error_log` when none is bound): `BabelQueue: terminal drop, reason=dead_letter_disabled meta_id=... trace_id=...
queue=... attempts=...` (the same five fields are the log context). The body is never logged. An explicit
`on_unknown_urn => 'delete'` stays silent: it is the operator's choice.

### Idempotent consumption (opt-in)

Brokers deliver **at least once**: a redelivery after a missed ack — or a
fan-out — can hand a consumer the *same* message twice. Enable idempotency to
dedupe deliveries on the envelope's canonical per-message identity, `meta.id`,
so a duplicate delivery is a no-op and the first delivery runs the handler
**exactly once**. It is off by default and never changes the wire envelope.

Enable in `config/babelqueue.php`:

```php
'idempotency' => [
    'enabled'    => true,
    'store'      => 'redis',   // 'redis' | 'database' | 'memory'
    'connection' => null,      // Redis/DB connection name (null = its default)
    'ttl'        => 3600,      // in-flight claim TTL (seconds) — crash backstop
],
```

The default backends are **Laravel-native** and reuse infrastructure you already
run:

- `redis` — over a Laravel Redis (predis) connection.
- `database` — over a Laravel DB connection (PostgreSQL / MySQL / SQLite). Create
  the table once at deploy time:
  ```php
  DB::connection(config('babelqueue.idempotency.connection'))
      ->getPdo()
      ->exec(\BabelQueue\Idempotency\PdoStore::ddl(config('babelqueue.idempotency.table')));
  ```
- `memory` — single-process only (tests / a lone worker); not shared, not
  persistent.

`redis` and `database` are **claiming** stores: when two workers receive the same
`meta.id` concurrently, exactly one runs the handler and the other parks for
redelivery — closing the in-flight window, not just deduping after success.

It binds the php-sdk `IdempotencyStore` in the container, so you can rebind it to
a custom store:

```php
$this->app->instance(\BabelQueue\Idempotency\IdempotencyStore::class, new MyStore());
```

A thrown handler leaves the id **unmarked**, so retry / DLQ still apply and a
later delivery re-runs it. A message with no usable `meta.id` always runs
(fail-open).

## Known limits

**Redis Cluster (`babelqueue-redis`).** The queue name is used as given: put a hash tag in it (for example
`{default}`) and use the same name in every producer and consumer. Laravel 13's stock `redis` driver adds a tag to an
untagged name by itself; `babelqueue-redis` does not, so that the key stays the one the other SDKs read.

**SQS `overflow` and `credential_cache` (`babelqueue-sqs`).** These two settings of Laravel 13's stock `sqs` driver
are ignored. `overflow` would replace a large envelope with a pointer into a PHP cache that no other SDK can read, so a
message over the SQS size limit is rejected by SQS.

**Redis retry (`babelqueue-redis`).** `pop()` delegates to Laravel's `RedisQueue::pop`, whose atomic
reserve/migrate step is a Lua script that decodes and re-encodes the body with Redis' bundled `cjson`. On every retry
the body that goes back to Redis (and, via `:delayed`, to polyglot consumers) is therefore rewritten by `cjson`, not by
BabelQueue:

- integers with more than about 14 significant digits (order or payment IDs, `int64` values) lose precision;
- an empty `[]` is re-encoded as `{}`;
- an inbound `urn` alias is not moved into `job`, and the keys that message-envelope.md section 10 forbids
  (`timestamp`, `meta.ts`, `meta.max_retries`, `meta.attempts`, `meta.source`) are not removed.

This deviates from ADR-0031 (b)/(c), which ask for a re-emit that is byte-safe and strips forbidden keys. It predates
1.23 and is not fixed here, because it needs a BabelQueue-owned pop/release Lua script (a design decision, tracked as a
follow-up). The RabbitMQ, Artemis and SQS drivers are not affected: RabbitMQ and Artemis republish the original body
(only the alias and the forbidden keys are edited), SQS never rewrites it. Until then, keep identifiers longer than 14 digits
as strings in `data` when a job can be retried on Redis.

## Testing

```bash
composer install
vendor/bin/phpunit
```

## Links

- Website & docs (incl. the canonical wire contract): <https://babelqueue.com>
- Changelog: [CHANGELOG.md](CHANGELOG.md)

## License

MIT © Muhammet Şafak. See [LICENSE](LICENSE).
