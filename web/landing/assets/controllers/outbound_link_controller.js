import { Controller } from '@hotwired/stimulus';

export default class extends Controller {
    report({ target }) {
        const link = target.closest('a[href]');

        if (link === null || !link.protocol.startsWith('http') || link.host === window.location.host) {
            return;
        }

        window.posthog?.capture(
            'site:outbound_click',
            { link_host: link.host, link_url: link.origin + link.pathname },
            // The page can unload before a regular request leaves.
            { transport: 'sendBeacon' },
        );
    }
}
