{
  php,
  fetchFromGitHub,
  openssl,
}:

php.buildPecl {
  pname = "clickhouse";
  version = "0.15.1";

  src = fetchFromGitHub {
    owner = "iliaal";
    repo = "php_clickhouse";
    tag = "0.15.1";
    hash = "sha256-H6LiI2143LSJVjzqUpREI0VjPDv2bIfIDZykx7waB3I=";
  };

  buildInputs = [ openssl ];

  configureFlags = [
    "--enable-clickhouse-openssl"
  ];
}
