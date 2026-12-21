import { highlightCode } from "@lezer/highlight"
import { php } from "@codemirror/lang-php"
import { flowHighlightStyle, flowLightHighlightStyle } from "./themes/theme-flow.js"
import { Decoration, EditorView, hoverTooltip, showTooltip } from "@codemirror/view"
import { RangeSetBuilder, StateField } from "@codemirror/state"
import {
    activeParameterIndex,
    documentationUrl,
    enclosingCall,
    parseImports,
    symbolAt,
    tokenize
} from "./php_analysis.js"
import { parameterText, shortClassName } from "./php_signature.js"

const signatureParser = php({ plain: true }).language.parser

function highlighted(code) {
    const span = document.createElement("span")
    const style = document.documentElement.getAttribute("data-theme") === "dark" ? flowHighlightStyle : flowLightHighlightStyle

    highlightCode(code, signatureParser.parse(code), style, (text, classes) => {
        if (classes === "") {
            span.append(text)

            return
        }

        const token = document.createElement("span")
        token.className = classes
        token.textContent = text
        span.append(token)
    }, () => span.append("\n"))

    return span
}

const SIGNATURE_LINE_LIMIT = 64

function signatureElement(entry, activeIndex = -1, wrapLongSignature = false) {
    const code = document.createElement("div")
    code.className = "cm-flow-tooltip-code"
    code.append(highlighted(`${entry.name}(`))

    const parameters = entry.parameters.map(parameterText)
    const wrapped = wrapLongSignature && `${entry.name}(${parameters.join(", ")})`.length > SIGNATURE_LINE_LIMIT

    parameters.forEach((text, index) => {
        if (wrapped) code.append("\n    ")
        else if (index > 0) code.append(", ")
        const span = highlighted(text)
        if (index === activeIndex) span.className = "cm-flow-active-parameter"
        code.append(span)
        if (wrapped) code.append(",")
    })

    if (wrapped) code.append("\n")

    const returns = entry.returns.map(shortClassName).join("|")
    code.append(highlighted(`)${returns ? ` : ${returns}` : ""}`))

    return code
}

function textElement(text, className) {
    const element = document.createElement("div")
    element.className = className
    element.textContent = text

    return element
}

function documentationLink(url) {
    const link = document.createElement("a")
    link.href = url
    link.target = "_blank"
    link.className = "cm-flow-documentation-link"
    link.textContent = "Documentation (Cmd/Ctrl + click)"

    return link
}

function docSections(doc) {
    const sections = { description: [], badges: [], parameters: [], throws: [] }
    let continuation = sections.description

    for (const line of doc.split("\n")) {
        const tag = line.match(/^@([a-z-]+)\s*(.*)$/)

        if (!tag) {
            continuation?.push(line)
            continue
        }

        const [, name, rest] = tag
        const parameter = name === "param" ? rest.match(/(?:\.\.\.)?\$(\w+)\s*(?:-\s*)?(.*)$/) : null
        continuation = null

        if (parameter?.[2]) {
            const lines = [parameter[2]]
            sections.parameters.push({ name: parameter[1], lines })
            continuation = lines
        } else if (name === "throws") {
            sections.throws.push(shortClassName(rest.split(/\s+/)[0]))
        } else if (name === "lazy" || name === "deprecated") {
            sections.badges.push(rest ? `${name}: ${rest}` : name)
        }
    }

    return sections
}

function badgeElement(text) {
    const badge = document.createElement("span")
    badge.className = text.startsWith("deprecated") ? "cm-flow-tooltip-badge cm-flow-tooltip-badge-deprecated" : "cm-flow-tooltip-badge"
    badge.textContent = text

    return badge
}

function withInlineCode(text) {
    return text.split(/(\$?\w+(?:->\w+)*\(\)|\$\w+(?:->\w+)*)/).filter(part => part !== "").map(part => {
        if (!/^\$|\(\)$/.test(part)) return part

        const code = document.createElement("code")
        code.textContent = part

        return code
    })
}

function parameterDescription(text) {
    const description = document.createElement("dd")
    const deprecated = text.match(/^@deprecated\s*(.*)$/s)

    if (deprecated) {
        description.append(badgeElement("deprecated"), ...withInlineCode(deprecated[1]))
    } else {
        description.append(...withInlineCode(text))
    }

    return description
}

function docElement(doc) {
    const { description, badges, parameters, throws } = docSections(doc)
    const root = document.createElement("div")
    root.className = "cm-flow-tooltip-doc"

    if (badges.length > 0) {
        const row = document.createElement("div")
        row.className = "cm-flow-tooltip-badges"
        row.append(...badges.map(badgeElement))
        root.append(row)
    }

    const text = description.join("\n").trim()

    if (text) {
        const paragraph = textElement("", "cm-flow-tooltip-description")
        paragraph.append(...withInlineCode(text))
        root.append(paragraph)
    }

    if (parameters.length > 0) {
        const list = document.createElement("dl")
        list.className = "cm-flow-tooltip-parameters"

        parameters.forEach(({ name, lines }) => {
            const term = document.createElement("dt")
            term.textContent = `$${name}`
            list.append(term, parameterDescription(lines.join(" ")))
        })

        root.append(list)
    }

    if (throws.length > 0) root.append(textElement(`Throws ${throws.join(", ")}`, "cm-flow-tooltip-throws"))

    return root.childElementCount > 0 ? root : null
}

export function infoElement(entry, heading = null, url = entry.url) {
    const root = document.createElement("div")

    if (heading) root.append(textElement(heading, "cm-flow-tooltip-heading"))

    root.append(signatureElement(entry, -1, true))

    const doc = entry.doc ? docElement(entry.doc) : null
    if (doc) root.append(doc)

    if (url) root.append(documentationLink(url))

    return root
}

function withDocumentationLink(element, url) {
    if (!url) return element

    const root = document.createElement("div")
    root.append(element, documentationLink(url))

    return root
}

function symbolElement(symbol) {
    const url = documentationUrl(symbol)

    switch (symbol.kind) {
        case "function":
            return infoElement(symbol.entry, symbol.entry.namespace, url)
        case "method":
            return infoElement(symbol.entry, symbol.owner, url)
        case "constant":
            return withDocumentationLink(textElement(`${symbol.owner}::${symbol.name}`, "cm-flow-tooltip-code"), url)
        case "class":
            return withDocumentationLink(textElement(symbol.fqn, "cm-flow-tooltip-code"), url)
        case "variable":
            return symbol.types.length > 0
                ? textElement(`${symbol.name}: ${symbol.types.join("|")}`, "cm-flow-tooltip-code")
                : null
    }

    return null
}

export const flowHover = hoverTooltip((view, pos) => {
    const symbol = symbolAt(view.state, pos)
    const dom = symbol ? symbolElement(symbol) : null

    if (!dom) return null

    return { pos: symbol.from, end: symbol.to, above: true, create: () => ({ dom }) }
})

function signatureTooltip(state) {
    const selection = state.selection.main

    if (!selection.empty) return null

    const { tokens, unterminated } = tokenize(state.sliceDoc(0, selection.head))

    if (unterminated === "comment") return null

    const call = enclosingCall(tokens, parseImports(tokenize(state.doc.toString()).tokens))

    if (!call || call.entry.parameters.length === 0) return null

    return {
        pos: call.open.start,
        above: true,
        strictSide: true,
        create: () => {
            const dom = signatureElement(call.entry, activeParameterIndex(call))
            dom.classList.add("cm-flow-signature")
            return { dom }
        }
    }
}

export const flowSignatureHints = StateField.define({
    create: signatureTooltip,
    update: (tooltip, transaction) => transaction.docChanged || transaction.selection
        ? signatureTooltip(transaction.state)
        : tooltip,
    provide: field => showTooltip.from(field)
})

export const flowDocumentationLinks = EditorView.domEventHandlers({
    mousedown(event, view) {
        if (!(event.metaKey || event.ctrlKey)) return false

        const pos = view.posAtCoords({ x: event.clientX, y: event.clientY })
        const documentation = pos === null ? null : documentationUrl(symbolAt(view.state, pos))

        if (!documentation) return false

        event.preventDefault()
        window.open(documentation, "_blank")

        return true
    }
})

export function flowTypeLinks(links) {
    const decorations = (view) => {
        const builder = new RangeSetBuilder()
        const text = view.state.doc.toString()

        for (const match of text.matchAll(/[A-Za-z_][A-Za-z0-9_]*/g)) {
            if (Object.hasOwn(links, match[0]) && text[match.index - 1] !== "$") {
                builder.add(match.index, match.index + match[0].length, Decoration.mark({ class: "cm-type-link", attributes: { "data-type-link": links[match[0]] } }))
            }
        }

        return builder.finish()
    }

    return [
        EditorView.decorations.of(decorations),
        EditorView.domEventHandlers({
            click(event) {
                const link = event.target.closest?.("[data-type-link]")

                // A drag that selected text is a copy, not a click on the link.
                if (!link || window.getSelection()?.toString()) return false

                event.preventDefault()

                if (event.metaKey || event.ctrlKey) window.open(link.dataset.typeLink, "_blank")
                else window.location.assign(link.dataset.typeLink)

                return true
            }
        }),
    ]
}

export const flowTooltips = [flowHover, flowSignatureHints, flowDocumentationLinks]
