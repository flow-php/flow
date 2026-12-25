---
package: flow-php/symfony-clickhouse-bundle
seo_title: "Installing Symfony ClickHouse Bundle"
seo_description: >
  How to install flow-php/symfony-clickhouse-bundle in your PHP project using Composer.
---

# Symfony ClickHouse Bundle

[PACKAGE_NAV:install]

[TOC]

## Composer

```bash
composer require flow-php/symfony-clickhouse-bundle:~--FLOW_PHP_VERSION--
```

## Core Dependencies

- [flow-php/clickhouse](/documentation/installation/packages/clickhouse.md)
- [flow-php/filesystem](/documentation/installation/packages/filesystem.md)
- [symfony/config](https://packagist.org/packages/symfony/config)
- [symfony/console](https://packagist.org/packages/symfony/console)
- [symfony/dependency-injection](https://packagist.org/packages/symfony/dependency-injection)
- [symfony/http-kernel](https://packagist.org/packages/symfony/http-kernel)

## Suggested Dependencies

- [flow-php/symfony-telemetry-bundle](/documentation/installation/packages/symfony-telemetry-bundle.md): for traces,
  metrics and logs of the queries
- [symfony/lock](https://packagist.org/packages/symfony/lock): for a migrations lock outside the database
  (`migrations.lock.type: symfony`)
- [symfony/web-profiler-bundle](https://packagist.org/packages/symfony/web-profiler-bundle): for the ClickHouse panels of
  the web profiler in dev
