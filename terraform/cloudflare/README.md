# Cloudflare Terraform

Terraform runs in the nix shell, from this directory:

```shell
nix-shell --arg with-terraform true
cd terraform/cloudflare
terraform init
terraform plan
```

## State

The state is in the R2 bucket `flow-php-terraform-state`, under the key `cloudflare/terraform.tfstate`. Terraform
reads and writes it through the `s3` backend in `versions.tf`. A lock file next to the state stops two runs at the
same time.

The bucket is not managed by this configuration. It was created by hand, with an R2 API token that has "Object Read
& Write" on this bucket only.

## Credentials

`terraform` in the nix shell runs through [fnox](https://fnox.jdx.dev). fnox reads the secrets below and gives them
to terraform only. Nothing is exported to the shell.

| Secret                  | Terraform reads it as                     |
|-------------------------|-------------------------------------------|
| `CLOUDFLARE_API_TOKEN`  | the token of the provider                 |
| `TF_VAR_account_id`     | the variable `account_id`                 |
| `TF_VAR_zone_id`        | the variable `zone_id`                    |
| `AWS_ACCESS_KEY_ID`     | the access key ID of the state bucket     |
| `AWS_SECRET_ACCESS_KEY` | the secret access key of the state bucket |
| `AWS_ENDPOINT_URL_S3`   | the S3 endpoint of the account in R2      |

`fnox.toml` in the repository root names the secrets. Your provider goes into `fnox.local.toml`, which git ignores.
An example for 1Password, where each value is `item/field` in the vault:

```toml
[providers.op]
type = "1password"
vault = "my-vault"

[secrets]
CLOUDFLARE_API_TOKEN = { provider = "op", value = "cloudflare-api-token/credential" }
TF_VAR_account_id = { provider = "op", value = "terraform-account-id/credential" }
TF_VAR_zone_id = { provider = "op", value = "terraform-zone-id/credential" }
AWS_ACCESS_KEY_ID = { provider = "op", value = "cloudflare-terraform-state-token/access_key_id" }
AWS_SECRET_ACCESS_KEY = { provider = "op", value = "cloudflare-terraform-state-token/secret_access_key" }
AWS_ENDPOINT_URL_S3 = { provider = "op", value = "cloudflare-terraform-state-token/s3_endpoint" }
```

The [Secrets](/documentation/contributing/nix.md#secrets) section of the nix page has the full setup.
