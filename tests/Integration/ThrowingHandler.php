<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Integration;

use RuntimeException;

/** A URN handler that always fails (used by {@see FailedJobsUuidFailerTest}). */
final class ThrowingHandler
{
    public function handle(): void
    {
        throw new RuntimeException('handler failed');
    }
}
