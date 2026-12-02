import { Controller } from "@hotwired/stimulus"

export default class extends Controller {
    static targets = ["article", "bar"]

    connect() {
        this.frame = null
        this.resizes = new ResizeObserver(() => this.schedule())
        this.resizes.observe(this.articleTarget)
        this.update()
    }

    disconnect() {
        this.resizes.disconnect()
        cancelAnimationFrame(this.frame)
    }

    schedule() {
        if (this.frame !== null) {
            return
        }

        this.frame = requestAnimationFrame(() => {
            this.frame = null
            this.update()
        })
    }

    update() {
        const article = this.articleTarget.getBoundingClientRect()
        const distance = article.height - window.innerHeight

        this.barTarget.hidden = distance <= 0
        this.barTarget.style.setProperty(
            "--reading-progress",
            distance <= 0 ? 0 : Math.min(1, Math.max(0, -article.top / distance)),
        )
    }
}
