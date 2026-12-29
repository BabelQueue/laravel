<?php

declare(strict_types=1);

namespace BabelQueue\Queue\Concerns;

use BabelQueue\Contracts\ShouldQueuePolyglot;
use Illuminate\Queue\Attributes\Delay;

/**
 * Keeps polyglot jobs on the polyglot wire when Laravel bulk-pushes: some of its `bulk()` paths build the payloads
 * themselves (PHP `serialize()`) instead of calling `push()` / `later()`. The using queue decides which paths those
 * are and sends a batch holding a polyglot job through {@see pushOneByOne()}.
 */
trait PublishesPolyglotBatches
{
    /**
     * @param  array<array-key, mixed>  $jobs
     */
    private function containsPolyglot(array $jobs): bool
    {
        foreach ($jobs as $job) {
            if ($job instanceof ShouldQueuePolyglot) {
                return true;
            }
        }

        return false;
    }

    /**
     * @param  array<array-key, mixed>  $jobs
     * @param  mixed  $data
     * @param  string|null  $queue
     */
    private function pushOneByOne(array $jobs, $data, $queue): void
    {
        foreach ($jobs as $job) {
            $delay = $this->delayOf($job);

            if (isset($delay)) {
                $this->later($delay, $job, $data, $queue);
            } else {
                $this->push($job, $data, $queue);
            }
        }
    }

    /** The job's own delay, read the way the installed Laravel reads it (13 also has a `#[Delay]` attribute). */
    private function delayOf(mixed $job): mixed
    {
        if (! is_object($job)) {
            return null;
        }

        // The attribute class and its reader both arrived in Laravel 13.
        if (class_exists(Delay::class)) {
            return $this->getAttributeValue($job, Delay::class, 'delay');
        }

        return $job->delay ?? null;
    }
}
