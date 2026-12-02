import { Controller } from '@hotwired/stimulus';

export default class extends Controller {
    static targets = ['menu'];

    closeOutside({ target }) {
        this.#close(this.menuTargets.filter((menu) => !(target instanceof Node && menu.contains(target))));
    }

    closeAll() {
        this.#close(this.menuTargets);
    }

    #close(menus) {
        menus
            // On a phone the menus are sections of the page, not floating panels, and they stay open.
            .filter((menu) => getComputedStyle(menu.lastElementChild).position === 'absolute')
            .forEach((menu) => { menu.open = false; });
    }
}
