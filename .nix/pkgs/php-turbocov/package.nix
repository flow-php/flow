{
  php,
  fetchFromGitHub,
  pcre2,
}:

php.buildPecl {
  pname = "turbocov";
  version = "0.1.2";

  src = fetchFromGitHub {
    owner = "shipmonk-rnd";
    repo = "turbocov";
    tag = "0.1.2";
    hash = "sha256-Qjm9I8+98I9McwiSTDaczwsMMd+gAzVMQKkJTkH/whw=";
  };

  buildInputs = [ pcre2.dev ];
}
