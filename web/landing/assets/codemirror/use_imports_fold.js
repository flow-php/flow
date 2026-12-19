import { foldService, codeFolding, syntaxTree, ensureSyntaxTree, foldedRanges, foldEffect, unfoldEffect, foldState } from "@codemirror/language"
import { GutterMarker, gutter } from "@codemirror/view"

export const foldChevron = (open) => `<svg class="fold-chevron" viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${open ? 'm6 9 6 6 6-6' : 'm9 6 6 6-6 6'}"/></svg>`

const IMPORT_PREAMBLE_NODES = ['TextInterpolation', 'LineComment', 'BlockComment', 'DeclareStatement', 'NamespaceDefinition']

const useImportsRangeIn = (state, tree) => {
    let first = null
    let last = null
    let importCount = 0

    for (let child = tree.topNode.firstChild; child; child = child.nextSibling) {
        if (child.name === 'NamespaceUseDeclaration') {
            first ??= child
            last = child
            importCount += state.sliceDoc(child.from, child.to).split(',').length
            continue
        }

        if (!IMPORT_PREAMBLE_NODES.includes(child.name) || (child.name === 'NamespaceDefinition' && !state.sliceDoc(child.from, child.to).trimEnd().endsWith(';'))) {
            break
        }
    }

    if (first === null) {
        return null
    }

    return { from: state.doc.lineAt(first.from).from, to: state.doc.lineAt(last.to).to, importCount }
}

export const useImportsRange = (state) => useImportsRangeIn(state, ensureSyntaxTree(state, state.doc.length, 500) ?? syntaxTree(state))

const useImportsFoldService = foldService.of((state, lineStart) => {
    const range = useImportsRangeIn(state, syntaxTree(state))

    return range && lineStart === range.from ? { from: range.from, to: range.to } : null
})

const useImportsPlaceholder = codeFolding({
    preparePlaceholder: (state, range) => {
        const useBlock = useImportsRangeIn(state, syntaxTree(state))

        return useBlock && useBlock.from === range.from && useBlock.to === range.to ? useBlock.importCount : null
    },
    placeholderDOM: (view, onclick, importCount) => {
        if (importCount === null) {
            const placeholder = document.createElement('span')
            placeholder.className = 'cm-foldPlaceholder'
            placeholder.textContent = '\u2026'
            placeholder.title = 'Unfold'
            placeholder.setAttribute('aria-label', 'Unfold')
            placeholder.onclick = onclick

            return placeholder
        }

        const label = `Show the ${importCount} use imports`
        const placeholder = document.createElement('button')
        placeholder.type = 'button'
        placeholder.className = 'cm-foldPlaceholder cm-useImportsPlaceholder'
        placeholder.textContent = `use \u2026 ${importCount} imports`
        placeholder.title = label
        placeholder.setAttribute('aria-label', label)
        placeholder.onclick = (event) => {
            const firstUnfoldedLine = view.posAtDOM(placeholder)
            onclick(event)

            if (view.state.readOnly) {
                view.scrollDOM.focus()

                return
            }

            view.dispatch({ selection: { anchor: firstUnfoldedLine } })
            view.focus()
        }

        return placeholder
    },
})

export const useImportsFold = [useImportsFoldService, useImportsPlaceholder]

const isFolded = (state, range) => {
    let folded = false
    foldedRanges(state).between(range.from, range.to, (from, to) => {
        folded ||= from === range.from && to === range.to
    })

    return folded
}

class UseImportsMarker extends GutterMarker {
    constructor(folded) {
        super()
        this.folded = folded
    }

    eq(other) {
        return other.folded === this.folded
    }

    toDOM() {
        const marker = document.createElement('button')
        marker.type = 'button'
        marker.className = 'cm-useImportsMarker'
        marker.innerHTML = foldChevron(!this.folded)
        marker.title = this.folded ? 'Show the use imports' : 'Hide the use imports'
        marker.setAttribute('aria-label', marker.title)
        marker.setAttribute('aria-expanded', String(!this.folded))

        return marker
    }
}

export const useImportsGutter = gutter({
    class: 'cm-useImportsGutter',
    lineMarker: (view, line) => {
        const range = useImportsRange(view.state)

        return range && line.from === range.from ? new UseImportsMarker(isFolded(view.state, range)) : null
    },
    lineMarkerChange: (update) => update.startState.field(foldState, false) !== update.state.field(foldState, false),
    domEventHandlers: {
        click: (view, line) => {
            const range = useImportsRange(view.state)

            if (!range || line.from !== range.from) {
                return false
            }

            view.dispatch({ effects: (isFolded(view.state, range) ? unfoldEffect : foldEffect).of({ from: range.from, to: range.to }) })
            view.dom.querySelector('.cm-useImportsMarker')?.focus()

            return true
        },
    },
})
