resource "cloudflare_list" "example_redirects" {
  account_id  = cloudflare_account.account.id
  name        = "example_redirects"
  kind        = "redirect"
  description = "Old example addresses"
  items = [
    for row in csvdecode(file("${path.module}/redirects.csv")) : {
      redirect = {
        source_url            = "flow-php.com${row.source}"
        target_url            = "https://flow-php.com${row.target}"
        status_code           = 301
        preserve_query_string = true
      }
    }
  ]
}

resource "cloudflare_ruleset" "bulk_redirects" {
  account_id  = cloudflare_account.account.id
  name        = "Bulk redirects"
  description = "Redirects old example addresses"
  kind        = "root"
  phase       = "http_request_redirect"
  rules = [
    {
      ref         = "example_redirects"
      description = "Old example addresses"
      expression  = "http.request.full_uri in $example_redirects"
      action      = "redirect"
      action_parameters = {
        from_list = { name = "example_redirects", key = "http.request.full_uri" }
      }
      enabled = true
    }
  ]
  depends_on = [cloudflare_list.example_redirects]
}
