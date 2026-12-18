resource "cloudflare_bot_management" "flow_php" {
  zone_id               = cloudflare_zone.flow_php.id
  ai_bots_protection    = "disabled"
  is_robots_txt_managed = false
}

import {
  id = var.zone_id
  to = cloudflare_bot_management.flow_php
}
