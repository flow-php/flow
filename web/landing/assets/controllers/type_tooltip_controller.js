import { Controller } from '@hotwired/stimulus'

let open = null

const close = () => {
    open?.remove()
    open = null
}

document.addEventListener('keydown', (event) => {
    if (event.key === 'Escape') close()
})

export default class extends Controller {
    show() {
        if (!window.matchMedia('(hover: hover)').matches) return

        close()
        open = document.createElement('div')
        open.className = 'type-tooltip'
        open.setAttribute('role', 'tooltip')
        const name = document.createElement('div')
        name.className = 'cm-flow-tooltip-code'
        name.textContent = this.element.dataset.typeFqn
        if (this.element.dataset.typeNote) {
            const note = document.createElement('div')
            note.className = 'type-tooltip-note'
            note.textContent = this.element.dataset.typeNote
            open.append(note)
        }

        open.append(name)
        document.body.append(open)

        const link = this.element.getBoundingClientRect()
        const box = open.getBoundingClientRect()
        const besideFits =
            this.element.dataset.typeTooltipBeside !== undefined && link.right + 12 + box.width <= window.innerWidth - 8
        const left = besideFits ? link.right + 12 : Math.max(8, Math.min(link.left, window.innerWidth - box.width - 8))
        const above = link.top - box.height - 6 < 8 ? link.bottom + 6 : link.top - box.height - 6
        const top = besideFits ? Math.max(8, link.top + (link.height - box.height) / 2) : above

        open.style.left = `${left}px`
        open.style.top = `${top}px`
    }

    hide() {
        close()
    }

    disconnect() {
        close()
    }
}
