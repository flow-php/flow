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

resource "cloudflare_ruleset" "api_reference_redirects" {
  zone_id     = cloudflare_zone.flow_php.id
  name        = "API reference redirects"
  description = "Redirects old phpDocumentor addresses to the API reference hub"
  kind        = "zone"
  phase       = "http_request_dynamic_redirect"

  rules = [
    {
      ref         = "phpdocumentor_to_api_hub"
      action      = "redirect"
      expression  = "(starts_with(http.request.uri.path, \"/documentation/api/adapter\") or starts_with(http.request.uri.path, \"/documentation/api/bridge\") or starts_with(http.request.uri.path, \"/documentation/api/cli\") or starts_with(http.request.uri.path, \"/documentation/api/core\") or starts_with(http.request.uri.path, \"/documentation/api/lib\"))"
      description = "Old phpDocumentor addresses"
      action_parameters = {
        from_value = {
          status_code           = 301
          preserve_query_string = false
          target_url = {
            value = "https://flow-php.com/documentation/api/"
          }
        }
      }
      enabled = true
    }
  ]
}
