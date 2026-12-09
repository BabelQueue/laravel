<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Integration;

use BabelQueue\Consumer\BabelQueueDispatcher;
use BabelQueue\Consumer\DeadLetterPublisher;
use BabelQueue\Queue\BabelQueueRedisQueue;
use BabelQueue\Queue\Jobs\BabelQueueJob;
use BabelQueue\Tests\Support\ConformanceResults;
use BabelQueue\Tests\TestCase;
use Illuminate\Contracts\Redis\Factory as RedisFactory;
use Illuminate\Redis\Connections\Connection;
use Illuminate\Support\Carbon;

/**
 * The behavioural `redis_layout` conformance blocks (zset layout, broker-bindings.md section 1.1 / 1.6,
 * ADR-0033) executed against a real Redis through the real queue class: `migrate`, `reserve`,
 * `pcall_poison`, `release`, `dlq_key` (the default DLQ key of a dead-letter, ADR-0043) and `dlq_disabled` (the DLQ-off terminal drop, ADR-0044; conformance 1.13.0). Since 1.14.0 every `pcall_poison` case also expects `notify: 0` (the poison pop consumes its wake-up token); the legacy-only `legacy_retry_delay` block is skipped (ADR-0033). The `delayed_score` block and the pure `redis_delay` section run in
 * `Feature/AdapterConformanceTest` (no Redis needed).
 *
 * Runner contract (manifest `redis_layout`): when `BQ_REQUIRE_REDIS` is set and Redis is unreachable the
 * runner FAILS; when it is unset the blocks are recorded as skipped with an ADR-cited reason.
 */
final class RedisLayoutConformanceTest extends TestCase
{
    private const LIVE_SUBS = ['migrate', 'reserve', 'pcall_poison', 'release', 'dlq_key', 'dlq_disabled'];

    /** Legacy `:processing` layout blocks: Laravel's Redis layout is the zset one only (ADR-0033). */
    private const LEGACY_SUBS = [
        'processing_sweep', 'processing_token', 'late_ack', 'identical_copies', 'retry_after_null',
        'lrem_count', 'malformed_member', 'orphan', 'legacy_release_gate', 'legacy_dlq_gate', 'legacy_dlq_key', 'legacy_dlq_disabled', 'legacy_retry_delay',
    ];

    /** @param \Illuminate\Foundation\Application $app */
    protected function defineEnvironment($app): void
    {
        $url = getenv('BABELQUEUE_TEST_REDIS') ?: 'redis://127.0.0.1:6379';
        $parts = parse_url($url) ?: [];

        $app['config']->set('database.redis.client', 'predis');
        $app['config']->set('database.redis.bqtest', [
            'host' => $parts['host'] ?? '127.0.0.1',
            'port' => $parts['port'] ?? 6379,
            'database' => isset($parts['path']) ? (int) ltrim((string) $parts['path'], '/') : 0,
        ]);
    }

    public function test_legacy_processing_layout_blocks_do_not_apply_to_laravel(): void
    {
        foreach (self::LEGACY_SUBS as $sub) {
            ConformanceResults::skipAll(
                'redis_layout',
                'ADR-0033: the legacy :processing layout (broker-bindings.md section 1.7) is not used by the Laravel-compatible zset layout of this package; legacy mode belongs to the SDKs that implement it',
                $sub,
            );
        }

        $this->addToAssertionCount(1);
    }

    public function test_redis_layout_behavioural_blocks_against_a_real_redis(): void
    {
        $connection = $this->reachableConnection();

        if ($connection === null) {
            if (getenv('BQ_REQUIRE_REDIS') !== false && getenv('BQ_REQUIRE_REDIS') !== '') {
                $this->fail('BQ_REQUIRE_REDIS is set but Redis is not reachable (set BABELQUEUE_TEST_REDIS): the redis_layout blocks cannot be skipped (manifest runner contract)');
            }

            foreach (self::LIVE_SUBS as $sub) {
                ConformanceResults::skipAll(
                    'redis_layout',
                    'ADR-0033: no reachable Redis (BABELQUEUE_TEST_REDIS unset or down) and BQ_REQUIRE_REDIS is not set; the behavioural blocks need a real Redis',
                    $sub,
                );
            }
            $this->addToAssertionCount(1);
            $this->markTestSkipped('No reachable Redis: redis_layout behavioural blocks skipped (set BABELQUEUE_TEST_REDIS).');
        }

        foreach (self::LIVE_SUBS as $sub) {
            ConformanceResults::each('redis_layout', function (\stdClass $case) use ($connection): void {
                $this->runCase($connection, $case);
            }, $sub, true);
        }
    }

    private function reachableConnection(): ?Connection
    {
        if (! getenv('BABELQUEUE_TEST_REDIS')) {
            return null;
        }

        try {
            /** @var Connection $connection */
            $connection = $this->app['redis']->connection('bqtest');
            $connection->eval('return 1', 0);

            return $connection;
        } catch (\Throwable) {
            return null;
        }
    }

    private function runCase(Connection $connection, \stdClass $case): void
    {
        $queueName = (string) $case->queue;
        $base = 'queues:' . $queueName;

        // `dlq_disabled` (ADR-0044): with the BabelQueue DLQ disabled Laravel fails an exhausted job and an unknown
        // URN under `fail` into `failed_jobs` (the Laravel exception, ADR-0037 decision 4), which is not a terminal
        // drop, so those rows are skipped; the `dead_letter` strategy row is the terminal drop and runs.
        foreach ($case->steps as $step) {
            if ($step->op === 'terminal' && ($step->trigger === 'handler_fails' || ($step->on_unknown_urn ?? null) === 'fail')) {
                ConformanceResults::skipCase('ADR-0037 decision 4 and ADR-0044: with the BabelQueue DLQ disabled an exhausted job and an unknown URN under `fail` go to failed_jobs (the Laravel exception), not to a terminal drop');
            }
        }

        $keys = [
            $base, $base . ':delayed', $base . ':reserved', $base . ':notify',
            $base . '.dlq', $base . '.dlq:notify', $queueName . '.dlq',
        ];

        $retryAfter = property_exists($case, 'retry_after') ? ($case->retry_after === null ? null : (int) $case->retry_after) : 90;
        $batch = property_exists($case, 'migration_batch_size') ? (int) $case->migration_batch_size : -1;

        $factory = $this->app->make(RedisFactory::class);
        $queue = new BabelQueueRedisQueue($factory, $queueName, 'bqtest', $retryAfter, null, false, $batch);
        $queue->setContainer($this->app);
        $queue->setConnectionName('babelqueue-redis');

        // The `dead_letter` op drives the package's real DLQ path with its DEFAULT naming: the publisher
        // gets no `queue`/`connection`/`suffix`, so it writes `<queue>.dlq` on the message's own connection.
        $this->app['config']->set('queue.connections.babelqueue-redis', [
            'driver' => 'babelqueue-redis',
            'connection' => 'bqtest',
            'queue' => $queueName,
            'retry_after' => $retryAfter ?? 90,
        ]);
        $this->app->instance(BabelQueueDispatcher::class, new BabelQueueDispatcher(
            $this->app,
            [],
            'fail',
            0,
            new DeadLetterPublisher($this->app['queue'], ['enabled' => true]),
        ));

        $this->clear($connection, $keys);

        try {
            $this->seedState($connection, $base, $case->state);

            /** @var array<string, mixed> $reservations */
            $reservations = [];

            foreach ($case->steps as $step) {
                Carbon::setTestNow(Carbon::createFromTimestamp((int) floor((float) $step->now)));
                $expect = $step->expect ?? null;

                switch ($step->op) {
                    case 'push_delayed':
                        (new \ReflectionMethod($queue, 'laterRaw'))->invoke($queue, $step->delay, $step->body, $queueName);
                        break;
                    case 'migrate':
                        (new \ReflectionMethod($queue, 'migrate'))->invoke($queue, $base);
                        break;
                    case 'reserve':
                        $job = $queue->pop($queueName);
                        $outcome = $this->outcomeOf($job);
                        if (isset($step->as)) {
                            $reservations[(string) $step->as] = $job;
                        }
                        if ($expect !== null && isset($expect->outcome)) {
                            self::assertSame($expect->outcome, $outcome, 'reserve outcome');
                        }
                        if ($expect !== null && isset($expect->handler_body)) {
                            self::assertNotNull($job, 'a handler body was expected');
                            self::assertSame($expect->handler_body, $job->getRawBody(), 'handler body is the raw member');
                        }
                        if ($expect !== null && isset($expect->reported_attempts)) {
                            self::assertNotNull($job);
                            self::assertSame((int) $expect->reported_attempts, $job->attempts(), 'reported attempts');
                        }
                        break;
                    case 'release':
                        $job = $reservations[(string) $step->reservation] ?? null;
                        self::assertNotNull($job, 'release of an unknown reservation');
                        $job->release($step->delay);
                        break;
                    case 'dead_letter':
                        $job = $reservations[(string) $step->reservation] ?? null;
                        self::assertNotNull($job, 'dead-letter of an unknown reservation');
                        if ($step->reason === 'poison') {
                            // The worker's poison route (ADR-0035): the raw body goes to the DLQ, then the reservation is acked.
                            self::assertTrue($job->isPoison(), 'a poison dead-letter needs a poison reservation');
                            self::assertTrue($this->app->make(BabelQueueDispatcher::class)->quarantinePoison($job));
                        } else {
                            // An exhausted message: the job's own fail() writes the DLQ record, then deletes the reservation.
                            $job->fail(null);
                        }
                        break;
                    case 'terminal':
                        $job = $reservations[(string) $step->reservation] ?? null;
                        self::assertNotNull($job, 'terminal step on an unknown reservation');
                        self::assertFalse($step->dead_letter, 'a terminal step runs with dead-lettering off');
                        self::assertSame('unknown_urn', $step->trigger);
                        $logged = $this->terminalDrop($job, (string) $step->on_unknown_urn);
                        $this->assertLogged($logged, $expect->logged ?? null, $job);
                        break;
                    default:
                        self::fail('unknown op ' . $step->op);
                }

                if ($expect !== null) {
                    $this->assertState($connection, $base, $expect);
                }
            }
        } finally {
            Carbon::setTestNow();
            $this->clear($connection, $keys);
        }
    }

    /**
     * Run the real consume path of a reserved job whose URN has no handler, with the DLQ disabled and the given
     * `on_unknown_urn` strategy, and capture the warnings logged meanwhile.
     *
     * @return list<array{0: string, 1: array<string, mixed>}> text and context of each warning
     */
    private function terminalDrop(BabelQueueJob $job, string $strategy): array
    {
        $records = [];
        $logger = \Mockery::mock(\Psr\Log\LoggerInterface::class);
        $logger->shouldReceive('warning')->andReturnUsing(function (string $text, array $context = []) use (&$records): void {
            $records[] = [$text, $context];
        });
        $this->app->instance('log', $logger);

        $this->app->instance(BabelQueueDispatcher::class, new BabelQueueDispatcher(
            $this->app,
            [],
            $strategy,
            0,
            new DeadLetterPublisher($this->app['queue'], ['enabled' => false]),
        ));

        $job->fire();

        return $records;
    }

    /**
     * `expect.logged` (conformance 1.13.0): exactly one warning, whose `reason` is the expected one (a context
     * field or the `reason=<value>` substring) and which names the body's `meta.id`, `trace_id` and the queue.
     *
     * @param  list<array{0: string, 1: array<string, mixed>}>  $records
     */
    private function assertLogged(array $records, ?\stdClass $logged, BabelQueueJob $job): void
    {
        self::assertNotNull($logged, 'a terminal step expects a logged warning');
        self::assertCount(1, $records, 'exactly one warning per terminal drop');
        [$text, $context] = $records[0];
        $body = json_decode($job->getRawBody(), true, 512, JSON_THROW_ON_ERROR);

        self::assertSame($logged->reason, $context['reason'] ?? null, 'reason field');
        self::assertStringContainsString('reason=' . $logged->reason, $text);
        self::assertStringContainsString((string) $body['meta']['id'], $text, 'meta.id');
        self::assertStringContainsString((string) $body['trace_id'], $text, 'trace_id');
        self::assertStringContainsString((string) $job->getQueue(), $text, 'queue');
    }

    /**
     * `empty` for no job, `poison` when the reserve script handed the raw element over untouched (a decodable
     * envelope is reserved as the re-encoded member with `attempts` incremented, so it never equals the raw body)
     * or when the body fails the version gate (conformance 1.12.0, error-handling.md section 7: `meta.schema_version`
     * missing, `null` or not `1`; the script decodes and re-encodes such a body, so the Lua alone does not tell),
     * `delivered` otherwise. The outcome is derived here from the Lua result and from the decoded body, not from
     * the SDK; the SDK's own poison test ({@see BabelQueueJob::isPoison()}) must agree with it, so a divergence
     * between the two fails here.
     */
    private function outcomeOf(?BabelQueueJob $job): string
    {
        if ($job === null) {
            return 'empty';
        }

        $poison = $job->getReservedJob() === $job->getRawBody() || ! $this->hasSupportedVersion($job->getRawBody());
        $outcome = $poison ? 'poison' : 'delivered';

        self::assertSame($poison, $job->isPoison(), 'BabelQueueJob::isPoison() disagrees with the reserve outcome');

        return $outcome;
    }

    /** The version gate, read straight off the raw body: `meta.schema_version` must be the integer 1. */
    private function hasSupportedVersion(string $body): bool
    {
        $decoded = json_decode($body);

        return $decoded instanceof \stdClass
            && ($decoded->meta ?? null) instanceof \stdClass
            && ($decoded->meta->schema_version ?? null) === 1;
    }

    /** @param list<string> $keys */
    private function clear(Connection $connection, array $keys): void
    {
        $connection->eval("for i = 1, #KEYS do redis.call('del', KEYS[i]) end return 1", count($keys), ...$keys);
    }

    private function seedState(Connection $connection, string $base, \stdClass $state): void
    {
        $ready = $this->members($state->ready ?? [], $state->ready_generate ?? null);
        foreach ($ready as $member) {
            $connection->eval("return redis.call('rpush', KEYS[1], ARGV[1])", 1, $base, $member);
        }

        $delayed = $this->entries($state->delayed ?? [], $state->delayed_generate ?? null);
        foreach ($delayed as [$member, $score]) {
            $connection->eval("return redis.call('zadd', KEYS[1], ARGV[1], ARGV[2])", 1, $base . ':delayed', $this->scoreArg($score), $member);
        }

        foreach ($this->entries($state->reserved ?? [], null) as [$member, $score]) {
            $connection->eval("return redis.call('zadd', KEYS[1], ARGV[1], ARGV[2])", 1, $base . ':reserved', $this->scoreArg($score), $member);
        }

        for ($i = 0; $i < (int) ($state->notify ?? 0); $i++) {
            $connection->eval("return redis.call('rpush', KEYS[1], '1')", 1, $base . ':notify');
        }
    }

    private function assertState(Connection $connection, string $base, \stdClass $expect): void
    {
        if (property_exists($expect, 'ready') || property_exists($expect, 'ready_generate')) {
            $want = $this->members($expect->ready ?? [], $expect->ready_generate ?? null);
            /** @var list<string> $got */
            $got = $connection->eval("return redis.call('lrange', KEYS[1], 0, -1)", 1, $base);
            self::assertSame($want, array_map('strval', $got), 'ready list');
        }

        if (property_exists($expect, 'notify')) {
            $length = $connection->eval("return redis.call('llen', KEYS[1])", 1, $base . ':notify');
            self::assertSame((int) $expect->notify, (int) $length, 'notify tokens');
        }

        $length = static fn (string $key): int => (int) $connection->eval("return redis.call('llen', KEYS[1])", 1, $key);

        // The default DLQ (ADR-0043): the zset layout writes `<queue>.dlq` as an ordinary queue (prefixed list
        // plus one notify token); the bare `<queue>.dlq` of the legacy layout must stay empty.
        if (property_exists($expect, 'ready_count')) {
            self::assertSame((int) $expect->ready_count, $length($base), 'ready count');
        }
        if (property_exists($expect, 'dlq_count')) {
            self::assertSame((int) $expect->dlq_count, $length($base . '.dlq'), 'DLQ list');
        }
        if (property_exists($expect, 'dlq_notify_count')) {
            self::assertSame((int) $expect->dlq_notify_count, $length($base . '.dlq:notify'), 'DLQ notify tokens');
        }
        if (property_exists($expect, 'other_layout_dlq_count')) {
            self::assertSame((int) $expect->other_layout_dlq_count, $length(substr($base, strlen('queues:')) . '.dlq'), 'bare DLQ list');
        }

        foreach (['delayed', 'reserved'] as $set) {
            if (! property_exists($expect, $set) && ! property_exists($expect, $set . '_generate')) {
                continue;
            }

            $want = $this->entries($expect->{$set} ?? [], $expect->{$set . '_generate'} ?? null);
            $got = $this->zrange($connection, $base . ':' . $set);

            self::assertCount(count($want), $got, $set . ' size');

            $unmatched = $got;
            foreach ($want as [$wantMember, $wantScore, $wantJson]) {
                $found = null;
                foreach ($unmatched as $index => [$gotMember, $gotScore]) {
                    if ($this->scoreOf($wantScore) !== $gotScore) {
                        continue;
                    }
                    if ($wantJson === null ? $gotMember === $wantMember : $this->sameJson($wantJson, $gotMember)) {
                        $found = $index;
                        break;
                    }
                }
                self::assertNotNull($found, $set . ' is missing an entry with score ' . var_export($wantScore, true) . ': ' . ($wantMember ?? json_encode($wantJson)));
                unset($unmatched[$found]);
            }
        }
    }

    /**
     * `{}` vs `[]` stay distinct because both sides are decoded without the assoc flag. Object key order is
     * not significant: the reserve Lua re-encodes the body with `cjson`, which emits keys in Lua table
     * order, not in the producer's order (JSON objects are unordered; list order is kept).
     */
    private function sameJson(mixed $want, string $gotRaw): bool
    {
        try {
            $got = json_decode($gotRaw, false, 512, JSON_THROW_ON_ERROR);
        } catch (\JsonException) {
            return false;
        }

        return json_encode($this->canonical($want), JSON_PRESERVE_ZERO_FRACTION)
            === json_encode($this->canonical($got), JSON_PRESERVE_ZERO_FRACTION);
    }

    /** Sort object keys recursively; arrays (lists) keep their order and objects stay objects. */
    private function canonical(mixed $value): mixed
    {
        if (is_array($value)) {
            return array_map(fn (mixed $item): mixed => $this->canonical($item), $value);
        }

        if ($value instanceof \stdClass) {
            $members = get_object_vars($value);
            ksort($members, SORT_STRING);

            $out = new \stdClass();
            foreach ($members as $key => $item) {
                $out->{(string) $key} = $this->canonical($item);
            }

            return $out;
        }

        return $value;
    }

    /**
     * @param  list<mixed>  $listed
     * @return list<string>
     */
    private function members(array $listed, mixed $generate): array
    {
        $out = array_map('strval', $listed);

        if ($generate instanceof \stdClass) {
            for ($i = 0; $i < (int) $generate->count; $i++) {
                $out[] = sprintf((string) $generate->member, $i);
            }
        }

        return $out;
    }

    /**
     * @param  list<mixed>  $listed
     * @return list<array{0: ?string, 1: int|float|string, 2: mixed}> member, score, decoded-json-or-null
     */
    private function entries(array $listed, mixed $generate): array
    {
        $out = [];
        foreach ($listed as $entry) {
            if (property_exists($entry, 'member_json') || property_exists($entry, 'body_json')) {
                $json = property_exists($entry, 'member_json') ? $entry->member_json : $entry->body_json;
                $out[] = [null, $entry->score, $json];
                continue;
            }
            $out[] = [(string) $entry->member, $entry->score, null];
        }

        if ($generate instanceof \stdClass) {
            for ($i = 0; $i < (int) $generate->count; $i++) {
                $out[] = [sprintf((string) $generate->member, $i), $generate->score, null];
            }
        }

        return $out;
    }

    /** @return list<array{0: string, 1: float}> */
    private function zrange(Connection $connection, string $key): array
    {
        /** @var list<string> $flat */
        $flat = $connection->eval("return redis.call('zrange', KEYS[1], 0, -1, 'WITHSCORES')", 1, $key);
        $out = [];
        for ($i = 0; $i + 1 < count($flat); $i += 2) {
            $out[] = [(string) $flat[$i], $this->scoreOf($flat[$i + 1])];
        }

        return $out;
    }

    private function scoreOf(mixed $score): float
    {
        if (is_string($score)) {
            $lower = strtolower($score);
            if ($lower === 'inf' || $lower === '+inf') {
                return INF;
            }
            if ($lower === '-inf') {
                return -INF;
            }
        }

        return (float) $score;
    }

    private function scoreArg(mixed $score): string
    {
        return is_string($score) ? $score : (string) $score;
    }
}
