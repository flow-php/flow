import { Controller } from '@hotwired/stimulus'

export default class extends Controller {
    static targets = ['input', 'row']

    filter() {
        const query = this.inputTarget.value.trim().toLowerCase()

        this.rowTargets.forEach((row) => {
            row.hidden = query !== '' && !row.dataset.name.includes(query)
        })
    }
}
