<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Unit;

use BabelQueue\Queue\BabelQueueRedisQueue;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/** `queue:retry` resets `attempts` in the raw body without a decode/encode round trip. */
final class BodyWithAttemptsResetTest extends TestCase
{
    /** @return iterable<string, array{0: string, 1: string}> */
    public static function bodies(): iterable
    {
        yield 'empty objects survive' => ['{"job":"urn:x","data":{},"attempts":2}', '{"job":"urn:x","data":{},"attempts":0}'];
        yield 'nested empty objects, escapes and float spelling' => [
            '{"data":{"o":{},"l":[],"f":1.0,"s":"é\/"},"attempts":17,"meta":{"schema_version":1}}',
            '{"data":{"o":{},"l":[],"f":1.0,"s":"é\/"},"attempts":0,"meta":{"schema_version":1}}',
        ];
        yield 'a nested attempts key is not the counter' => ['{"data":{"attempts":5},"attempts":1}', '{"data":{"attempts":5},"attempts":0}'];
        yield 'no attempts' => ['{"job":"urn:x","data":{}}', '{"job":"urn:x","data":{}}'];
        yield 'attempts is not numeric' => ['{"job":"urn:x","attempts":"3"}', '{"job":"urn:x","attempts":"3"}'];
        yield 'not json' => ['not-json', 'not-json'];
        yield 'top-level list' => ['[1,{}]', '[1,{}]'];
        yield 'empty string' => ['', ''];
    }

    #[DataProvider('bodies')]
    public function test_only_the_attempts_literal_changes(string $body, string $expected): void
    {
        $this->assertSame($expected, BabelQueueRedisQueue::bodyWithAttemptsReset($body));
    }
}
