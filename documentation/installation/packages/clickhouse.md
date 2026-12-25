---
package: flow-php/clickhouse
seo_title: "Installing ClickHouse Library"
seo_description: >
  How to install flow-php/clickhouse in your PHP project using Composer.
---

# ClickHouse Library

[PACKAGE_NAV:install]

[TOC]

## Composer

```bash
composer require flow-php/clickhouse:~--FLOW_PHP_VERSION--
```

## Core Dependencies

- `ext-curl`: the client uses the HTTP interface of ClickHouse
- `ext-json`: the client reads and writes rows as JSON
- [flow-php/types](https://packagist.org/packages/flow-php/types)
- [flow-php/telemetry](https://packagist.org/packages/flow-php/telemetry)

## Suggested Extensions

`ext-clickhouse` lets the client use the
[native protocol](/documentation/components/libs/clickhouse/client-connection.md#native-protocol) of ClickHouse:

```bash
pie install iliaal/php_clickhouse
```
