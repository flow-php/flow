<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Double\Unresolvable;

use Flow\Documentation\Tests\Double\Api\Describable;
use Flow\Documentation\Tests\Double\Api\Option;
use Vendor\Missing\Contract;

// @mago-expect analysis:non-existent-class-like
final class UnresolvableStep implements Contract, Describable
{
    public const string NAME = 'unresolvable';

    public function describe(): string
    {
        return 'unresolvable';
    }

    public function configure(Option $option): void {}
}
