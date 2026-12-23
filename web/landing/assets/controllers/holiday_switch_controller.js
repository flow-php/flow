import { Controller } from '@hotwired/stimulus';

export default class extends Controller {
    connect() {
        this.sync();
    }

    toggle() {
        const root = document.documentElement;
        const choice = root.dataset.holiday === 'on' ? 'off' : 'on';
        const url = new URL(window.location.href);

        root.dataset.holiday = choice;
        localStorage.setItem('holiday', choice);

        if (url.searchParams.has('holiday')) {
            url.searchParams.set('holiday', choice);
            window.history.replaceState(window.history.state, '', url);
        }

        document.dispatchEvent(new CustomEvent('holiday:changed'));
        window.posthog?.capture('site:holiday_change', { holiday_effects: choice });
    }

    sync() {
        this.element.setAttribute('aria-checked', String(document.documentElement.dataset.holiday === 'on'));
    }

    pause() {
        document.documentElement.toggleAttribute('data-holiday-paused', document.hidden);
    }
}
