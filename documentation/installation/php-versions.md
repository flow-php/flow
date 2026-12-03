---
seo_title: PHP Versions
seo_description: >
  Flow supports PHP 8.5 and 8.6. Read which PHP versions Flow supports, which version is used for development,
  and how to use Flow on an older PHP version.
---

# PHP Versions

[DOC_LINK:/documentation/introduction.md]

[TOC]

Flow supports PHP 8.5 and 8.6.

## Policy

Flow supports the PHP versions in [active support](https://www.php.net/supported-versions.php). An actively supported
version gets fixes for reported bugs and security issues, and regular point releases.

There is one exception: in 2026, Flow skips PHP 8.4, which is in active support until 31 Dec 2026.

| Version | Initial release | Active support until |
|---------|-----------------|----------------------|
| 8.5     | 20 Nov 2025     | 31 Dec 2027          |
| 8.6     | 19 Nov 2026     | 31 Dec 2028          |

## Development Version

Flow is developed and tested first on PHP 8.5. The development shell (`nix-shell`) starts PHP 8.5 by default.
See [Environment](/documentation/contributing/environment/).

## Older PHP Versions

Flow releases up to `0.48.x` support PHP 8.3 and 8.4. You can still install them with composer, but they get no new
features: Flow is developed on the `1.x` branch until release 1.0.

A paid custom branch is available for an older PHP version that did not reach its end of life.
