import { Controller } from "@hotwired/stimulus"
import { PolarEmbedCheckout } from "@polar-sh/checkout/embed"

export default class extends Controller {
    static values = { url: String, listing: String }

    connect() {
        const url = new URL(this.urlValue)

        for (const [name, value] of Object.entries(this.#source())) {
            url.searchParams.set(name, value)
        }

        this.element.href = url.toString()
    }

    open(event) {
        event.preventDefault()

        const theme = document.documentElement.getAttribute("data-theme") === "dark" ? "dark" : "light"

        window.posthog?.capture("work_shop:checkout_open", { listing: this.listingValue, ...this.#source() })
        PolarEmbedCheckout.create(this.element.href, { theme })
    }

    #source() {
        const campaign = Object.fromEntries(
            [...new URLSearchParams(window.location.search)].filter(([name]) => name.startsWith("utm_")),
        )

        if (Object.keys(campaign).length > 0 || document.referrer === "") {
            return campaign
        }

        const referrer = new URL(document.referrer)

        return referrer.host === window.location.host
            ? { utm_source: referrer.host, utm_content: referrer.pathname }
            : { utm_source: referrer.host }
    }
}
