{
  php,
  lib,
  stdenv,
  rustPlatform,
  clang,
  llvmPackages,
  arrow-ext-version,
}:

let
  extensions = ../../../src/extension;
  extSrc = builtins.path {
    path = extensions;
    name = "arrow-ext-src";
    filter = path: type:
      let
        baseName = baseNameOf path;
        folder = builtins.head (lib.splitString "/" (lib.removePrefix "${toString extensions}/" (toString path)));
      in (folder == "arrow-ext" || folder == "parquet-engine") && !(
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
    pname = "php-arrow-ext";
    version = arrow-ext-version;

    src = extSrc;
    sourceRoot = "arrow-ext-src/arrow-ext";

    cargoLock.lockFile = ../../../src/extension/arrow-ext/Cargo.lock;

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
      ARROW_VERSION = arrow-ext-version;
    };

    installPhase = let
      targetDir = "target/${stdenv.hostPlatform.rust.rustcTargetSpec}/release";
    in ''
      runHook preInstall
      mkdir -p $out/lib/php/extensions
      cp ${targetDir}/libarrow${stdenv.hostPlatform.extensions.sharedLibrary} $out/lib/php/extensions/arrow.so
      runHook postInstall
    '';

    # CI and the release binaries build the vendored C libraries, so the shell does too
    dontCargoUseSystemLibs = true;

    doCheck = false;

    meta = with lib; {
      description = "Apache Arrow and Parquet bindings for flow-php/parquet (Rust)";
      license = licenses.asl20;
    };
  };
in
pkg // { extensionName = "arrow"; }
