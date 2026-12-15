# Parquet - Thrift Models

[TOC]

This page tells you how to regenerate the Thrift models of `flow-php/parquet`. A Thrift model is a PHP class that the
Thrift compiler generates from an IDL file. The models describe the Parquet footer and the page headers.

## Overview

The models live in `src/lib/parquet/src/Flow/Parquet/ThriftModel`. The compiler generates them from
`src/lib/parquet/src/Flow/Parquet/Resources/Thrift/parquet.thrift`.

`parquet.thrift` is the IDL file of [parquet-format](https://github.com/apache/parquet-format) 2.14.0. The only
Flow-specific edit is this line:

```thrift
namespace php Flow.Parquet.ThriftModel
```

The generated models use three runtime symbols: `Thrift\Type\TType`, `Thrift\Exception\TProtocolException` and
`Thrift\Protocol\TProtocol`. `flow-php/parquet` ships them in `src/lib/parquet/src/Thrift`, so no Thrift package is
installed.

## Development Setup

```bash
nix-shell --arg with-thrift true
```

The pinned nix shell with `with-thrift` gives you the Thrift 0.25.0 compiler. The default shell does not include it.

## Commands

Run the command from the repository root:

```bash
nix-shell --arg with-thrift true --run 'just gen-thrift'
```

`just gen-thrift` runs `bin/thrift.php parquet`. The script removes the current models, then runs
`thrift --gen php --out src/lib/parquet/src` on `parquet.thrift`. After that, `just fix` runs. If `thrift` is not on
`PATH`, the script stops and tells you to start the shell with `--arg with-thrift true`.

## Rules

- Do not edit the generated files. If a model rejects a value, fix the Flow code that sets the value.
