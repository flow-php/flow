import { Controller } from '@hotwired/stimulus'

export default class extends Controller {
    static targets = ['group', 'row', 'link']

    connect() {
        this.apply(new URLSearchParams(window.location.search).get('group'))
        this.reveal()
    }

    select(event) {
        if (event.metaKey || event.ctrlKey || event.shiftKey) return

        event.preventDefault()
        const group = event.params.group === this.active ? null : event.params.group

        this.apply(group)
        this.remember(group)
        event.currentTarget.closest('[popover]')?.hidePopover()
        if (group !== null) this.element.querySelector(`#group_${group}`)?.scrollIntoView()
    }

    reveal() {
        const id = decodeURIComponent(window.location.hash.slice(1))
        const card = id.startsWith('function_') ? document.getElementById(id) : null
        if (card === null) return

        const group = card.closest('[data-function-group]')?.dataset.functionGroup ?? null

        if (this.active !== null && group !== this.active) {
            this.apply(group)
            this.remember(group)
        }

        card.scrollIntoView()
    }

    apply(group) {
        const known = this.groupTargets.some((section) => section.dataset.functionGroup === group)
        this.active = known ? group : null

        this.groupTargets.forEach((section) => {
            section.hidden = this.active !== null && section.dataset.functionGroup !== this.active
        })
        this.rowTargets.forEach((row) => {
            row.classList.toggle('hidden', this.active !== null && row.dataset.group !== this.active)
        })
        this.linkTargets.forEach((link) => {
            if (link.dataset.functionFilterGroupParam === this.active) link.setAttribute('aria-current', 'true')
            else link.removeAttribute('aria-current')
        })
    }

    remember(group) {
        const url = new URL(window.location.href)

        if (group === null) url.searchParams.delete('group')
        else url.searchParams.set('group', group)
        url.hash = group === null ? '' : `group_${group}`

        window.history.replaceState(window.history.state, '', url)
    }
}
