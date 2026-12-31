{
  php,
  lib,
  stdenv,
  rustPlatform,
  clang,
  llvmPackages,
  flow-php-ext-version,
}:

let
  extensions = ../../../src/extension;
  extSrc = builtins.path {
    path = extensions;
    name = "flow-php-ext-src";
    filter = path: type:
      let
        baseName = baseNameOf path;
        folder = builtins.head (lib.splitString "/" (lib.removePrefix "${toString extensions}/" (toString path)));
      in (folder == "flow-php-ext" || folder == "parquet-engine") && !(
        baseName == "target" ||
        baseName == "vendor" ||
        baseName == "ext" ||
        baseName == ".gitignore" ||
        baseName == ".gitattributes" ||
        baseName == "composer.json" ||
        baseName == "composer.lock"
      );
  };
  pkg = rustPlatform.buildRustPackage {
    pname = "php-flow-php-ext";
    version = flow-php-ext-version;

    src = extSrc;
    sourceRoot = "flow-php-ext-src/flow-php-ext";

    cargoLock.lockFile = ../../../src/extension/flow-php-ext/Cargo.lock;

    nativeBuildInputs = [
      clang
      llvmPackages.libclang
      php.unwrapped
      php.unwrapped.dev
    ];

    env = {
      LIBCLANG_PATH = "${llvmPackages.libclang.lib}/lib";
      PHP_CONFIG = "${php.unwrapped.dev}/bin/php-config";
      PHP = "${php.unwrapped}/bin/php";
      FLOW_PHP_EXT_VERSION = flow-php-ext-version;
    };

    installPhase = let
      targetDir = "target/${stdenv.hostPlatform.rust.rustcTargetSpec}/release";
    in ''
      runHook preInstall
      mkdir -p $out/lib/php/extensions
      cp ${targetDir}/libflow_php${stdenv.hostPlatform.extensions.sharedLibrary} $out/lib/php/extensions/flow_php.so
      runHook postInstall
    '';

    # CI and the release binaries build the vendored C libraries, so the shell does too
    dontCargoUseSystemLibs = true;

    doCheck = false;

    meta = with lib; {
      description = "Flow PHP native extension (Rust) - native column backend, CSV/JSON readers, Parquet ETL through arrow-ext";
      license = licenses.asl20;
    };
  };
in
pkg // { extensionName = "flow_php"; }
