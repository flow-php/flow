import { Controller } from '@hotwired/stimulus'
import { EditorView, gutter, gutters, lineNumbers } from '@codemirror/view'
import { EditorState, Compartment } from '@codemirror/state'
import { foldEffect } from '@codemirror/language'
import { flowThemeExtension, flowLightThemeExtension } from '../codemirror/themes/theme-flow.js'
import { useImportsFold, useImportsGutter, useImportsRange } from '../codemirror/use_imports_fold.js'
import { languageExtension } from '../codemirror/languages.js'

const currentTheme = () => document.documentElement.getAttribute('data-theme') === 'dark'
    ? flowThemeExtension
    : flowLightThemeExtension

export default class extends Controller {
    static values = { language: String }

    #observer = null
    #view = null
    #themeCompartment = new Compartment()
    #onThemeChanged = () => this.#view?.dispatch({ effects: this.#themeCompartment.reconfigure(currentTheme()) })

    connect() {
        this.#observer = new IntersectionObserver((entries) => {
            if (entries.some(entry => entry.isIntersecting)) {
                this.#observer.disconnect()
                this.#mount()
            }
        }, { rootMargin: '200px' })
        this.#observer.observe(this.element)

        document.addEventListener('theme:changed', this.#onThemeChanged)
    }

    disconnect() {
        this.#observer?.disconnect()
        document.removeEventListener('theme:changed', this.#onThemeChanged)
        this.#view?.destroy()
        this.#view = null
        this.#pre()?.removeAttribute('hidden')
    }

    async #mount() {
        const source = (this.element.querySelector('[data-clipboard-text]')?.getAttribute('data-clipboard-text') ?? '').replace(/\n$/, '')
        const language = await languageExtension(this.languageValue, source)

        if (!this.element.isConnected) {
            return
        }

        this.#view = new EditorView({
            parent: this.element,
            state: EditorState.create({
                doc: source,
                extensions: [
                    EditorState.readOnly.of(true),
                    EditorView.editable.of(false),
                    EditorView.contentAttributes.of({ 'aria-label': 'Code sample' }),
                    this.#themeCompartment.of(currentTheme()),
                    language,
                    this.languageValue === 'php' ? useImportsFold : [],
                    gutters({ fixed: false }),
                    lineNumbers(),
                    this.element.querySelector(':scope > pre details.code-imports') ? useImportsGutter : gutter({ class: 'cm-useImportsGutter' }),
                ],
            }),
        })

        const range = this.languageValue === 'php' ? useImportsRange(this.#view.state) : null

        if (range) {
            this.#view.dispatch({ effects: foldEffect.of({ from: range.from, to: range.to }) })
        }

        this.#view.scrollDOM.setAttribute('tabindex', '0')
        this.#pre()?.setAttribute('hidden', '')
    }

    #pre() {
        return this.element.querySelector(':scope > pre')
    }
}
