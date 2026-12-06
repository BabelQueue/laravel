<?php

declare(strict_types=1);

namespace BabelQueue\Consumer;

use BabelQueue\Contracts\PolyglotMessage;
use Illuminate\Container\Container as IlluminateContainer;
use Illuminate\Contracts\Container\Container;
use Throwable;

/**
 * The warning record of a **terminal drop** (ADR-0044 decision 2): this adapter itself deletes (acks) a message that
 * was not handled and is kept nowhere, because the BabelQueue DLQ is disabled. The only such path is the
 * `dead_letter` strategy with the DLQ off (decision 7: an exhausted job and an unknown URN under `fail` go to
 * `failed_jobs` instead, the Laravel exception, and are not terminal drops).
 *
 * One record per drop through the application's logger (`log`), or `error_log` when there is none or it throws:
 *
 *     BabelQueue: terminal drop, reason=dead_letter_disabled meta_id=m-1 trace_id=t-1 queue=orders attempts=1
 *
 * The same five fields are also the log context (`reason`, `meta_id`, `trace_id`, `queue`, `attempts`). The body is
 * never logged and every value is stripped of control characters (a body is untrusted).
 */
final class TerminalDropLog
{
    public const DEAD_LETTER_DISABLED = 'dead_letter_disabled';

    private const MAX_FIELD = 256;

    /**
     * Write the one warning for `$message`. Never throws: a logging failure must not turn a drop into a retry.
     */
    public static function record(PolyglotMessage $message, string $reason, string $detail = '', ?Container $container = null): void
    {
        $meta = $message->getMeta();
        $fields = [
            'reason' => $reason,
            'meta_id' => self::clean(is_string($meta['id'] ?? null) ? $meta['id'] : ''),
            'trace_id' => self::clean($message->getTraceId()),
            'queue' => self::clean((string) $message->getQueue()),
            'attempts' => (string) $message->attempts(),
        ];

        $text = 'BabelQueue: terminal drop, ' . implode(' ', array_map(
            static fn (string $key, string $value): string => $key . '=' . $value,
            array_keys($fields),
            $fields,
        )) . ($detail === '' ? '' : ' -- ' . self::clean($detail));

        try {
            $container ??= IlluminateContainer::getInstance();
            if ($container->bound('log')) {
                $container->make('log')->warning($text, $fields);

                return;
            }
        } catch (Throwable) {
            // fall through to error_log: the drop is never silent
        }

        error_log($text);
    }

    private static function clean(string $value): string
    {
        $value = preg_replace('/[\x00-\x1F\x7F]+/', ' ', $value) ?? '';

        // The fields are also log context (JSON formatters): keep them valid UTF-8 and never cut a character in half.
        return mb_strcut(mb_scrub($value, 'UTF-8'), 0, self::MAX_FIELD, 'UTF-8');
    }
}
