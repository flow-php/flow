<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

use InvalidArgumentException;

final readonly class ChainCatalogProvider implements CatalogProvider
{
    /**
     * @var array<CatalogProvider>
     */
    private array $providers;

    public function __construct(CatalogProvider ...$providers)
    {
        $this->providers = $providers;
    }

    /**
     * @throws InvalidArgumentException
     */
    public function get(): Catalog
    {
        $catalog = new Catalog([]);

        foreach ($this->providers as $provider) {
            $catalog = $catalog->merge($provider->get());
        }

        return $catalog;
    }
}
