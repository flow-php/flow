# Nix - Development Environment

[TOC]

Nix is probably the easiest way to set up the development environment.

Before you start, make sure that Nix is installed.
If it is not installed, follow the official documentation to install it.

[Nix installation instructions](https://nixos.org/download/)

After you install Nix, go to the project folder and run this command to start your development environment:

```bash
nix-shell
```

> The first time that you use Nix, the download of all the dependencies takes some time.

> For full isolation, use the `nix-shell --pure` command. Nix then isolates your development environment from the system.

This command gives you all the tools and dependencies of the project in a new shell.
The default shell has Node.js 24.

By default, the shell uses [Starship](https://starship.rs/) for the bash prompt.
To override it, create `/.nix/shell/starship.toml` from the `/.nix/shell/starship.toml.dist` file.

After a change, run `nix-shell` again to apply it.

To use the php version from nix in your IDE, start a nix shell with `nix-shell`
and type:

```shell
type php
```

This command shows the path to the php version of the nix shell.
The output looks like this:

```shell
php is /nix/store/p2m5bamh01ncpwjxscdl11p2m9xy8aq6-php-with-extensions-8.x.y/bin/php
```

## php.ini

The nix shell has a predefined php.ini. If it is not sufficient for you, create your own php.ini file at this path:

`./.nix/php/lib/php.ini`

If that file is not there, the shell uses the default php.ini.dist from the same location.

## Turbocov

- `turbocov`: necessary for code coverage

To start the nix shell without the Turbocov extension, use the `--arg with-turbocov false` flag:

```shell
nix-shell --arg with-turbocov false
```

## Xdebug

- `xdebug`: necessary for debugging

To install the xdebug extension, start the nix shell with the `--arg with-xdebug true` flag:

```shell
nix-shell --arg with-xdebug true
```

To configure xdebug, create a file `./.nix/php/lib/xdebug.ini` with your xdebug configuration.

## Blackfire

- `blackfire`: necessary for profiling

To install the blackfire extension, start the nix shell with the `--arg with-blackfire true` flag:

```shell
nix-shell --arg with-blackfire true
```

The flag also appends `./.nix/php/lib/benchmark.ini.dist` to `php.ini`, as `--arg with-php-benchmark true` does. A
profile then runs with the same OPcache, JIT and `zend.assertions` configuration as a timed run.

To configure blackfire, create a file `./.nix/php/lib/blackfire.ini` with your blackfire configuration.

## Secrets

`gh`, `composer`, `blackfire` and `terraform` in the nix shell run through [fnox](https://fnox.jdx.dev).

fnox reads the secrets below from the provider that you choose. It gives them to the tool only. Nothing is exported
to the shell.

| Secret                   | Used by          | Becomes                     |
|--------------------------|------------------|-----------------------------|
| `GH_TOKEN`               | `gh`, `composer` | `GH_TOKEN`, `COMPOSER_AUTH` |
| `BLACKFIRE_CLIENT_ID`    | `blackfire`      | `BLACKFIRE_CLIENT_ID`       |
| `BLACKFIRE_CLIENT_TOKEN` | `blackfire`      | `BLACKFIRE_CLIENT_TOKEN`    |
| `CLOUDFLARE_API_TOKEN`   | `terraform`      | `CLOUDFLARE_API_TOKEN`      |
| `TF_VAR_account_id`      | `terraform`      | `TF_VAR_account_id`         |
| `TF_VAR_zone_id`         | `terraform`      | `TF_VAR_zone_id`            |
| `AWS_ACCESS_KEY_ID`      | `terraform`      | `AWS_ACCESS_KEY_ID`         |
| `AWS_SECRET_ACCESS_KEY`  | `terraform`      | `AWS_SECRET_ACCESS_KEY`     |
| `AWS_ENDPOINT_URL_S3`    | `terraform`      | `AWS_ENDPOINT_URL_S3`       |

`fnox.toml` names the secrets. Your provider goes into `fnox.local.toml`, which git ignores. Without that file, the
tools run without secrets.

To use them, add a `[providers]` section and the secrets that you need to `fnox.local.toml`. The
[fnox providers](https://fnox.jdx.dev/providers/overview) page shows the configuration of each provider.

An example for 1Password, where each value is `item/field` in the vault:

```toml
if_missing = "error"

[providers.op]
type = "1password"
vault = "my-vault"

[secrets]
GH_TOKEN = { provider = "op", value = "github-token/credential" }
BLACKFIRE_CLIENT_ID = { provider = "op", value = "blackfire/client-id" }
BLACKFIRE_CLIENT_TOKEN = { provider = "op", value = "blackfire/credential" }
```

fnox runs the `op` CLI from your `PATH`. With `if_missing = "error"`, a secret that fnox cannot read stops the tool
with the reason.

A `COMPOSER_AUTH` that you set yourself is kept. A command that prints its own secret, such as `gh auth token`, shows
it.

## Benchmarking PHP

The default shell runs PHP with a development configuration. OPcache is off for the CLI, so the JIT is also off.
`zend.assertions` is `1`. Turbocov is loaded. To time Flow with a production configuration:

```shell
nix-shell --arg with-php-benchmark true
```

The flag removes Turbocov, xdebug and blackfire. If you combine the flag with one of them, the shell fails at evaluation.
The flag appends `./.nix/php/lib/benchmark.ini.dist` to `php.ini`:

```ini
opcache.enable=1
opcache.enable_cli=1
opcache.jit=tracing
opcache.jit_buffer_size=128M
opcache.memory_consumption=256
opcache.interned_strings_buffer=32
opcache.max_accelerated_files=20000
opcache.validate_timestamps=1
zend.assertions=-1
```

On Linux, the flag also sets `opcache.huge_code_pages=1`. To override a value, create `./.nix/php/lib/benchmark.ini`.

## Changing PHP Versions

To change the PHP version, start the nix shell with the `--arg php-version 8.6` flag:

```shell
nix-shell --arg php-version 8.6
```

On PHP 8.6 the shell starts without protobuf, because nixpkgs does not build it for PHP 8.6 yet.

> Usually, do not change the PHP version. Development must always use the lowest supported PHP version.
>
> This feature is mostly for tests of new integrations
> or of the lowest and highest versions of dependencies.

## Optional Tool Groups

The nix shell has optional tool groups. You enable each group with a flag.
The default shell stays small, and you can still get the special tools.

### WASM Build Tools

```shell
nix-shell --arg with-wasm true
```

For more information, read the [WASM Interactive Playground Build](/documentation/contributing/wasm.md) page.

### Terraform

To add Terraform for infrastructure development:

```shell
nix-shell --arg with-terraform true
```

### pg-query-ext Extension (C)

```shell
nix-shell --arg with-pg-query-ext false --arg with-c true
```

For more information, read the [C pg-query Extension Development](/documentation/contributing/c.md) page.

### ClickHouse Extension

To add the `clickhouse` PHP extension for the native transport of `flow-php/clickhouse`:

```shell
nix-shell --arg with-clickhouse-ext true
```

### arrow-ext and flow-php-ext Extensions (Rust)

```shell
nix-shell --arg with-rust true
```

`with-arrow-ext` and `with-flow-php-ext` both default to `!with-rust`. This one flag therefore turns off the prebuilt
extensions for both.

For more information, read the [Rust Extension Development](/documentation/contributing/rust.md) page.

### Protobuf / gRPC Code Generation (protoc)

This flag adds `protoc` and `grpc_php_plugin` to the shell. You need them to generate the OTLP protobuf and gRPC PHP
classes again with `just gen-protobuf-otlp`.

```shell
nix-shell --arg with-protoc true
```

The default shell has the `ext-protobuf` PHP extension (`with-protobuf`, default `true`). To remove it, give `false`.

The `ext-grpc` PHP extension is not in the default shell (`with-grpc`, default `false`). Add it to run the tests of
the `grpc` PHPUnit group:

```shell
nix-shell --arg with-grpc true
```

### Reference Engines (DuckDB, Polars, Spark)

Each engine has its own flag. Enable only the engines that a comparison needs:

```shell
nix-shell --arg with-duckdb true --arg with-polars true --arg with-spark true --arg with-php-benchmark true
```

- `with-duckdb` adds the `duckdb` CLI.
- `with-polars` adds a `python3` with `polars` and `pyarrow`.
- `with-spark` adds `spark-submit` with its JDK, without R.

The scripts and the measurement rules are on the
[Benchmarks page](/documentation/contributing/benchmarks.md#reference-engines).

### Combining Multiple Options

You can combine many arguments:

```shell
nix-shell --arg with-terraform true --arg with-wasm true
```

## Local Webserver

To run the local webserver for the development of the Flow website, use the Symfony CLI app. The nix shell contains
it.

```shell
cd web/landing
symfony proxy:start
symfony server:start -d 
```

For more information, read:

- [How to use .wip domain for development](https://symfony.com/doc/current/setup/symfony_server.html#setting-up-the-local-proxy)
