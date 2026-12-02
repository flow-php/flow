import { Controller } from '@hotwired/stimulus';

export default class extends Controller {
    static targets = ['button', 'card', 'featured', 'menu'];

    #active = [];

    connect() {
        this.#show(decodeURIComponent(window.location.hash.slice(1)).split(',').filter((tag) => tag !== ''));
    }

    select({ currentTarget, params: { tag, kind } }) {
        this.#show(this.#active.includes(tag) ? this.#active.filter((active) => active !== tag) : [...this.#active, tag]);

        window.posthog?.capture('guides:filter_change', {
            filter: tag,
            filter_kind: kind,
            filter_selected: this.#active.includes(tag),
            filter_source: currentTarget.closest('[data-guide-card]') === null ? 'bar' : 'card',
            active_filters: this.#active,
            guides_shown: this.cardTargets.filter((card) => !card.hidden).length,
        });
    }

    closeMenus({ target }) {
        this.menuTargets
            .filter((menu) => !(target instanceof Node && menu.contains(target)))
            // On a phone the menus are sections of the page, not floating panels, and they stay open.
            .filter((menu) => getComputedStyle(menu.lastElementChild).position === 'absolute')
            .forEach((menu) => { menu.open = false; });
    }

    #show(tags) {
        const known = this.buttonTargets.map((button) => button.dataset.guideFilterTagParam);

        this.#active = tags.filter((tag) => known.includes(tag));

        this.cardTargets.forEach((card) => { card.hidden = !this.#matches(card, this.#active); });

        this.buttonTargets.forEach((button) => {
            const tag = button.dataset.guideFilterTagParam;
            const count = this.cardTargets.filter((card) => this.#matches(card, [...this.#active, tag])).length;

            button.setAttribute('aria-pressed', String(this.#active.includes(tag)));
            button.disabled = count === 0;
            button.querySelectorAll('[data-guide-tag-count]').forEach((element) => { element.textContent = String(count); });
        });

        this.menuTargets.forEach((menu) => {
            const selected = [...menu.querySelectorAll('button[aria-pressed="true"]')].map((button) => button.dataset.guideFilterTagParam);

            menu.querySelectorAll('[data-guide-filter-selected]').forEach((element) => {
                element.textContent = selected.length === 0 ? element.dataset.placeholder : selected.join(', ');
                element.toggleAttribute('data-active', selected.length > 0);
            });
        });

        this.featuredTargets.forEach((featured) => { featured.hidden = this.#active.length > 0; });

        history.replaceState(
            null,
            '',
            this.#active.length === 0 ? window.location.pathname : `#${this.#active.map(encodeURIComponent).join(',')}`,
        );
    }

    #matches(card, tags) {
        const own = JSON.parse(card.dataset.tags);

        return tags.every((tag) => own.includes(tag));
    }
}
