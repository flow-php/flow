import { Controller } from '@hotwired/stimulus';

const queryOf = (term) => {
    const trimmed = term.trim();

    if (/\S+@\S+\.\S+/.test(trimmed) || /\S{16,}/.test(trimmed)) {
        return null;
    }

    return trimmed.toLowerCase().slice(0, 64);
};

const SCOPES = ['All', 'DSL', 'API', 'Docs', 'Guides', 'Examples', 'Blog'];
const PAGE_KINDS = ['DSL', 'Docs', 'Guides', 'Examples', 'Blog'];
const GROUP_CAP = { DSL: 4, API: 4, Docs: 2, Guides: 2, Examples: 2, Blog: 2 };
const PAGE_SIZE = 20;
const DEBOUNCE_MS = 150;
const SETTLE_MS = 1000;
const RECENT_KEY = 'flow-search-recent';
const RECENT_LIMIT = 5;

const blogDate = new Intl.DateTimeFormat('en-US', { month: 'short', day: 'numeric', year: 'numeric', timeZone: 'UTC' });

const humanize = (slug) => slug.replace(/[-_]+/g, ' ').replace(/^\w/, (letter) => letter.toUpperCase());

const locationOf = (kind, data) => {
    const segments = data.url.split('#')[0].split('/').filter(Boolean);

    if (kind === 'DSL') return data.filters?.component?.[0] ?? humanize(segments[2] ?? 'DSL');

    if (kind === 'Guides') return 'Guide';

    if (kind === 'Blog') {
        const date = new Date(segments[1] ?? '');

        return Number.isNaN(date.getTime()) ? 'Blog' : blogDate.format(date);
    }

    if (kind === 'Examples') return humanize(segments[0] ?? 'Examples');

    return segments.slice(1, -1).map(humanize).join(' / ') || 'Docs';
};

const urlKey = (url) => url.split('#')[0];

const SYMBOL_SCOPE_LIMIT = 50;

const resultsLabel = (count) => `${count} ${count === 1 ? 'result' : 'results'}`;

export default class extends Controller {
    static targets = [
        'input',
        'tabs',
        'results',
        'footer',
        'summary',
        'groupTemplate',
        'pageTemplate',
        'dslTemplate',
        'symbolTemplate',
        'recentTemplate',
        'jumpTemplate',
        'zeroTemplate',
        'errorTemplate',
    ];
    static values = { bundlePath: String, issueUrl: String };

    #pagefind = null;
    #symbols = null;
    #symbolUrls = new Set();
    #isMac = /Mac|iPhone|iPad/.test(navigator.platform);
    #scope = 'All';
    #term = '';
    #count = 0;
    #reported = false;
    #rows = [];
    #selected = -1;
    #pending = [];
    #loadingMore = false;
    #sequence = 0;
    #timer = null;
    #focusTimer = null;
    #onKey = null;
    #onModalToggle = null;
    #trigger = null;
    #settleTimer = null;
    #unsettledQuery = null;
    #settledTerms = new Set();
    #onTriggerClick = (event) => {
        this.#trigger = event.target.closest?.('[data-search-trigger]')?.dataset.searchTrigger ?? null;
    };
    // beforetoggle is synchronous and never coalesced, unlike toggle, so every close reports and blurs.
    #onBeforeToggle = (event) => {
        if (event.newState === 'open') {
            this.#reported = false;
            this.#settledTerms = new Set();
            window.posthog?.capture('search:open', { search_trigger: this.#trigger ?? 'other' });
            this.#trigger = null;

            return;
        }

        clearTimeout(this.#focusTimer);
        clearTimeout(this.#timer);
        this.inputTarget.blur();
        this.#reportResultsView();
        this.#reportQuery();
    };

    connect() {
        this.#onKey = this.#handleKey.bind(this);
        this.#onModalToggle = this.#handleModalToggle.bind(this);

        document.addEventListener('keydown', this.#onKey);
        document.addEventListener('click', this.#onTriggerClick, true);
        this.element.addEventListener('toggle', this.#onModalToggle);
        this.element.addEventListener('beforetoggle', this.#onBeforeToggle);

        for (const hint of document.querySelectorAll('[data-search-shortcut]')) {
            hint.textContent = this.#isMac ? '\u2318 K' : 'Ctrl K';
        }
    }

    disconnect() {
        clearTimeout(this.#timer);
        clearTimeout(this.#focusTimer);
        clearTimeout(this.#settleTimer);
        document.removeEventListener('click', this.#onTriggerClick, true);

        if (this.#onKey) {
            document.removeEventListener('keydown', this.#onKey);
        }

        if (this.#onModalToggle) {
            this.element.removeEventListener('toggle', this.#onModalToggle);
        }

        this.element.removeEventListener('beforetoggle', this.#onBeforeToggle);
    }

    search() {
        this.#ensureSymbols();
        clearTimeout(this.#timer);
        clearTimeout(this.#settleTimer);
        this.#timer = setTimeout(() => this.#run(), DEBOUNCE_MS);
    }

    selectScope(event) {
        this.#setScope(event.currentTarget.dataset.scope, 'tab_click');
        this.inputTarget.focus();
    }

    navigate(event) {
        switch (event.key) {
            case 'ArrowDown':
            case 'ArrowUp':
                event.preventDefault();
                this.#select(this.#selected + (event.key === 'ArrowDown' ? 1 : -1));
                break;
            case 'Enter':
                if (this.#rows[this.#selected]) {
                    event.preventDefault();
                    this.#rows[this.#selected].click();
                }
                break;
            case 'Tab': {
                event.preventDefault();
                const step = event.shiftKey ? -1 : 1;
                this.#setScope(SCOPES[(SCOPES.indexOf(this.#scope) + step + SCOPES.length) % SCOPES.length], 'keyboard');
                break;
            }
            case 'Escape':
                // preventDefault keeps the query and also cancels the popover's own Escape close, so this is the one close path.
                event.preventDefault();
                this.element.hidePopover();
                break;
        }
    }

    open(event) {
        const showAll = event.target.closest('[data-show-all]');

        if (showAll) {
            this.#setScope(showAll.dataset.scope, 'show_all');
            this.inputTarget.focus();

            return;
        }

        const row = event.target.closest('[data-row]');

        if (!row) return;

        if ('recent' in row.dataset) {
            this.inputTarget.value = row.querySelector('[data-term]').textContent;
            this.inputTarget.focus();
            this.#run();

            return;
        }

        if (!('result' in row.dataset)) return;

        this.#remember(this.#term);
        this.#reportResultsView();
        this.#reportQuery();
        window.posthog?.capture('search:result_click', {
            search_query: queryOf(this.#term),
            result_position: this.#rows.indexOf(row) + 1,
            search_scope: this.#scope,
            result_kind: row.dataset.kind,
            ...(row.dataset.symbolKind ? { symbol_kind: row.dataset.symbolKind } : {}),
        });
    }

    async loadMore() {
        const results = this.resultsTarget;

        if (this.#scope === 'All' || this.#pending.length === 0 || this.#loadingMore) return;
        if (results.scrollTop + results.clientHeight < results.scrollHeight - 200) return;

        this.#loadingMore = true;
        const sequence = this.#sequence;
        const batch = await Promise.all(this.#pending.splice(0, PAGE_SIZE).map((result) => result.data()));
        this.#loadingMore = false;

        if (sequence !== this.#sequence) return;

        results.append(...batch.filter((data) => !this.#symbolUrls.has(urlKey(data.url))).map((data) => this.#resultRow(this.#scope, data)));
        this.#indexRows();
    }

    #setScope(scope, trigger) {
        const term = this.inputTarget.value.trim();

        if (scope !== this.#scope && term !== '') {
            window.posthog?.capture('search:scope_change', {
                search_scope: scope,
                previous_scope: this.#scope,
                scope_trigger: trigger,
                search_query: queryOf(term),
            });
        }

        clearTimeout(this.#timer);
        this.#scope = scope;
        this.#run();
    }

    async #run() {
        const term = this.inputTarget.value.trim();
        const sequence = ++this.#sequence;

        if (term === '') {
            this.#renderEmpty();

            return;
        }

        const [pagefind, symbols] = await Promise.all([this.#ensurePagefind(), this.#ensureSymbols()]);

        if (!pagefind || sequence !== this.#sequence) return;

        const scope = this.#scope;
        const groups = scope === 'All' ? SCOPES.slice(1) : [scope];
        // DSL is always searched: its totalFilters feed every tab count, and its pages are deduplicated against fn symbols.
        const pageKinds = [...new Set(['DSL', ...groups.filter((kind) => PAGE_KINDS.includes(kind))])];
        const responses = Object.fromEntries(
            await Promise.all(pageKinds.map(async (kind) => [kind, await pagefind.search(term, { filters: { kind } })])),
        );
        const counts = { ...(responses.DSL.totalFilters?.kind ?? {}) };
        const pages = Object.fromEntries(
            await Promise.all(
                pageKinds.map(async (kind) => [
                    kind,
                    await Promise.all(responses[kind].results.slice(0, scope === 'All' && kind !== 'DSL' ? GROUP_CAP[kind] : PAGE_SIZE).map((result) => result.data())),
                ]),
            ),
        );
        const matches = symbols ? symbols.rankSymbols(term, symbols.list, Infinity) : [];
        const functions = matches.filter((symbol) => symbol.kind === 'fn');
        const members = matches.filter((symbol) => symbol.kind !== 'fn');
        const symbolLimit = scope === 'All' ? GROUP_CAP.DSL : SYMBOL_SCOPE_LIMIT;

        this.#symbolUrls = new Set(functions.map((symbol) => urlKey(symbol.url)));

        const dslPages = pages.DSL.filter((data) => !this.#symbolUrls.has(urlKey(data.url)));
        counts.DSL = (counts.DSL ?? 0) - (pages.DSL.length - dslPages.length) + functions.length;
        counts.API = members.length;

        const rows = {
            ...pages,
            DSL: [...functions.slice(0, symbolLimit).map((symbol) => ({ symbol })), ...dslPages].slice(0, scope === 'All' ? GROUP_CAP.DSL : undefined),
            API: members.slice(0, scope === 'All' ? GROUP_CAP.API : SYMBOL_SCOPE_LIMIT).map((symbol) => ({ symbol })),
        };
        const total = SCOPES.slice(1).reduce((sum, kind) => sum + (counts[kind] ?? 0), 0);
        const count = scope === 'All' ? total : (counts[scope] ?? 0);

        if (sequence !== this.#sequence) return;

        this.#term = term;
        this.#count = count;
        this.#pending = PAGE_KINDS.includes(scope) ? responses[scope].results.slice(PAGE_SIZE) : [];
        this.#updateTabs(counts, total);
        this.#awaitSettle(term, scope, counts, total);

        if (count === 0) {
            this.#renderZero(term);

            return;
        }

        const nodes = [];

        groups.forEach((kind) => {
            if (rows[kind].length === 0) return;

            const more = scope === 'All' && (counts[kind] ?? 0) > GROUP_CAP[kind] ? counts[kind] : 0;
            nodes.push(this.#groupHeader(kind, more ? { scope: kind, count: more } : null));
            nodes.push(...rows[kind].map((data) => (data.symbol ? this.#symbolRow(data.symbol, symbols, term) : this.#resultRow(kind, data))));
        });

        this.#show(nodes, resultsLabel(count), 0);
    }

    async #ensurePagefind() {
        if (this.#pagefind) return this.#pagefind;

        try {
            const pagefind = await import(this.bundlePathValue + 'pagefind.js');
            await pagefind.options({ ranking: { pageLength: 0 } });
            await pagefind.init();
            await pagefind.filters();
            this.#pagefind = pagefind;
        } catch (error) {
            console.error('[site-search] Pagefind failed to load', error);
            this.#show([this.errorTemplateTarget.content.cloneNode(true)], '', -1);

            return null;
        }

        return this.#pagefind;
    }

    #ensureSymbols() {
        this.#symbols ??= Promise.all([
            import('../search/symbol_scorer.js'),
            import('../codemirror/completions/flow-symbols.js'),
            import('../codemirror/php_signature.js'),
        ])
            .then(([scorer, index, signature]) => ({ rankSymbols: scorer.rankSymbols, list: index.symbols, ...signature }))
            .catch((error) => {
                console.error('[site-search] Symbol index failed to load', error);

                return null;
            });

        return this.#symbols;
    }

    #renderEmpty() {
        clearTimeout(this.#settleTimer);
        this.#unsettledQuery = null;
        this.#term = '';
        this.#count = 0;
        this.#pending = [];
        this.#updateTabs(null, 0);

        const nodes = [];
        const recent = this.#recent();

        if (recent.length > 0) {
            nodes.push(this.#groupHeader('Recent searches', null));

            for (const term of recent) {
                const row = this.recentTemplateTarget.content.firstElementChild.cloneNode(true);
                const label = row.querySelector('[data-term]');
                label.textContent = term;
                label.classList.toggle('font-mono', term.includes('_'));
                nodes.push(row);
            }
        }

        nodes.push(this.jumpTemplateTarget.content.cloneNode(true));
        this.#show(nodes, 'Stored in this browser only', -1);
    }

    #renderZero(term) {
        const zero = this.zeroTemplateTarget.content.firstElementChild.cloneNode(true);
        zero.querySelector('[data-title]').textContent = `No results for "${term}"`;
        zero.querySelector('[data-issue]').href = `${this.issueUrlValue}?title=${encodeURIComponent(`Search: no results for "${term}"`)}`;
        this.#show([zero], '', -1);
    }

    #groupHeader(label, showAll) {
        const header = this.groupTemplateTarget.content.firstElementChild.cloneNode(true);
        header.querySelector('[data-label]').textContent = label;

        if (showAll) {
            const button = header.querySelector('[data-show-all]');
            button.hidden = false;
            button.textContent = `Show all ${showAll.count}`;
            button.dataset.scope = showAll.scope;
        }

        return header;
    }

    #resultRow(kind, data) {
        const template = kind === 'DSL' ? this.dslTemplateTarget : this.pageTemplateTarget;
        const row = template.content.firstElementChild.cloneNode(true);

        row.href = data.url;
        row.dataset.result = '';
        row.dataset.kind = kind;
        row.querySelector('[data-title]').textContent = data.meta?.title ?? data.url;

        row.querySelector('[data-where]').textContent = locationOf(kind, data);

        if (kind === 'DSL') {
            row.querySelector('[data-sub]').textContent = locationOf(kind, data);

            return row;
        }

        // The excerpt is the only HTML inserted: it comes from our own index and only carries <mark>.
        row.querySelector('[data-excerpt]').innerHTML = data.excerpt;

        return row;
    }

    #symbolRow(symbol, signature, term) {
        const row = this.symbolTemplateTarget.content.firstElementChild.cloneNode(true);
        const name = symbol.owner ? `${symbol.owner}::${symbol.name}` : symbol.name;
        const title = row.querySelector('[data-title]');
        const start = name.toLowerCase().indexOf(term.toLowerCase());

        row.href = symbol.url;
        row.dataset.symbolKind = symbol.kind;
        row.querySelector('[data-badge]').textContent = symbol.kind;
        row.querySelector('[data-badge]').dataset.badge = symbol.kind;
        row.querySelector('[data-namespace]').textContent = symbol.namespace;
        row.querySelector('[data-where]').textContent = symbol.kind === 'fn' ? 'DSL' : 'API reference';

        if (start < 0) {
            title.append(name);
        } else {
            const mark = document.createElement('mark');
            mark.textContent = name.slice(start, start + term.length);
            title.append(name.slice(0, start), mark, name.slice(start + term.length));
        }

        if (symbol.kind !== 'class') {
            const returns = symbol.returns.map(signature.shortClassName).join('|');
            title.append(`(${symbol.parameters.map(signature.parameterText).join(', ')})${returns ? ` : ${returns}` : ''}`);
        }

        return row;
    }

    #show(nodes, summary, selected) {
        this.resultsTarget.replaceChildren(...nodes);
        this.resultsTarget.scrollTop = 0;
        this.summaryTarget.textContent = summary;
        this.#indexRows();

        if (selected < 0) {
            this.#clearSelection();
        } else {
            this.#select(selected);
        }
    }

    #indexRows() {
        this.#rows = [...this.resultsTarget.querySelectorAll('[data-row]')];
        this.#rows.forEach((row, index) => {
            row.id = `search-option-${index}`;
        });
    }

    #clearSelection() {
        this.#selected = -1;
        this.#rows.forEach((row) => row.setAttribute('aria-selected', 'false'));
        this.inputTarget.removeAttribute('aria-activedescendant');
    }

    #select(index) {
        if (this.#rows.length === 0) {
            this.#clearSelection();

            return;
        }

        this.#selected = (index + this.#rows.length) % this.#rows.length;
        this.#rows.forEach((row, position) => row.setAttribute('aria-selected', String(position === this.#selected)));

        const row = this.#rows[this.#selected];
        this.inputTarget.setAttribute('aria-activedescendant', row.id);
        row.scrollIntoView({ block: 'nearest' });
    }

    #updateTabs(counts, total) {
        for (const tab of this.tabsTarget.querySelectorAll('[data-scope]')) {
            const scope = tab.dataset.scope;
            const count = counts === null ? null : scope === 'All' ? total : (counts[scope] ?? 0);
            const active = scope === this.#scope;

            tab.setAttribute('aria-selected', String(active));
            tab.classList.toggle('is-empty', count === 0);
            tab.querySelector('[data-count]').textContent = count === null ? '' : String(count);

            if (active) {
                tab.scrollIntoView({ block: 'nearest', inline: 'nearest' });
            }
        }
    }

    #recent() {
        try {
            const stored = JSON.parse(window.localStorage.getItem(RECENT_KEY) ?? '[]');

            return Array.isArray(stored) ? stored.filter((term) => typeof term === 'string').slice(0, RECENT_LIMIT) : [];
        } catch {
            return [];
        }
    }

    #remember(term) {
        if (!term) return;

        const recent = [term, ...this.#recent().filter((stored) => stored !== term)].slice(0, RECENT_LIMIT);

        try {
            window.localStorage.setItem(RECENT_KEY, JSON.stringify(recent));
        } catch {
            // Blocked storage only disables recent searches.
        }
    }

    #reportResultsView() {
        if (this.#reported || !this.#term) return;

        this.#reported = true;
        window.posthog?.capture('search:results_view', {
            search_query: queryOf(this.#term),
            result_count: this.#count,
            search_scope: this.#scope,
            zero_results: this.#count === 0,
        });
    }

    #awaitSettle(term, scope, counts, total) {
        clearTimeout(this.#settleTimer);

        if (!this.element.matches(':popover-open')) return;

        this.#unsettledQuery = { term, scope, counts, total };
        this.#settleTimer = setTimeout(() => this.#reportQuery(), SETTLE_MS);
    }

    #reportQuery() {
        clearTimeout(this.#settleTimer);

        const query = this.#unsettledQuery;
        this.#unsettledQuery = null;

        if (!query || this.#settledTerms.has(query.term)) return;

        this.#settledTerms.add(query.term);
        window.posthog?.capture('search:query', {
            search_query: queryOf(query.term),
            search_scope: query.scope,
            result_count: query.total,
            result_count_dsl: query.counts.DSL ?? 0,
            result_count_api: query.counts.API ?? 0,
            result_count_docs: query.counts.Docs ?? 0,
            result_count_guides: query.counts.Guides ?? 0,
            result_count_examples: query.counts.Examples ?? 0,
            result_count_blog: query.counts.Blog ?? 0,
            query_index: this.#settledTerms.size,
        });
    }

    #handleKey(event) {
        const shortcut = event.key.toLowerCase() === 'k'
            && (this.#isMac ? event.metaKey : event.ctrlKey)
            && !event.shiftKey
            && !event.altKey;
        const isOpen = this.element.matches(':popover-open');

        if (shortcut) {
            event.preventDefault();

            if (isOpen) {
                this.inputTarget.focus();
            } else {
                this.#trigger = 'shortcut';
                this.element.showPopover();
            }

            return;
        }

        if (event.key !== '/' || isOpen) return;

        const target = event.target;
        const tag = (target?.tagName || '').toLowerCase();
        const typing = tag === 'input' || tag === 'textarea' || target?.isContentEditable;

        if (typing && !this.element.contains(target)) return;

        event.preventDefault();
        this.#trigger = 'slash';
        this.element.showPopover();
    }

    async #handleModalToggle(event) {
        if (event.newState !== 'open') return;

        this.#focusTimer = setTimeout(() => {
            this.inputTarget.focus();
            this.inputTarget.select();
        }, 50);

        this.#ensureSymbols();

        if (this.inputTarget.value.trim() === '') {
            this.#renderEmpty();
            await this.#ensurePagefind();

            return;
        }

        this.#run();
    }
}
