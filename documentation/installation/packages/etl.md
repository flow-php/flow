---
package: flow-php/etl
seo_title: "Installing Flow PHP ETL (Core)"
seo_description: >
  How to install flow-php/etl in your PHP project using Composer.
---

# Flow PHP ETL (Core)

[PACKAGE_NAV:install]

[TOC]

## Composer

```bash
composer require flow-php/etl:~--FLOW_PHP_VERSION--
```

## Core Dependencies

- [brick/math](https://packagist.org/packages/brick/math)
- [psr/simple-cache](https://packagist.org/packages/psr/simple-cache)

## Suggested Extensions

- `ext-bcmath`: for more precise calculations (bundled with PHP, enable via your system package manager)
- `ext-sodium`: recommended for `process_launcher()`, see
  [Parallel Processing](/documentation/components/core/parallel-processing.md)

## Optional Extension

The [flow_php extension](/documentation/components/extensions/flow-php-ext.md) stores columns as Arrow arrays, see
[Column Backend](/documentation/components/core/column-backend.md). `flow-php/etl` conflicts with `ext-flow_php <0.45`.

```bash
pie install flow-php/flow-php-ext
```
