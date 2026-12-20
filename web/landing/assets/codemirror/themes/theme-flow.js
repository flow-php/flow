import { EditorView } from "@codemirror/view"
import { HighlightStyle, syntaxHighlighting } from "@codemirror/language"
import { tags as t } from "@lezer/highlight"

export const flowTheme = EditorView.theme({
    "& img": {
        margin: "0 !important",
        maxWidth: "none !important",
        borderRadius: "0 !important"
    },
    "& img.cm-widgetBuffer": {
        height: "1em !important"
    },
    "&": {
        backgroundColor: "#1b1925",
        color: "#f8f8f2",
        height: "100%"
    },
    ".cm-scroller": {
        fontFamily: "var(--code-font-family)"
    },
    ".cm-content": {
        fontSize: "var(--code-font-size)",
        lineHeight: "var(--code-line-height)",
        padding: "var(--code-padding-y) 0",
        caretColor: "#f8f8f2"
    },
    ".cm-line": {
        padding: "0 2px 0 var(--code-padding-x)"
    },
    ".cm-cursor, .cm-dropCursor": {
        borderLeftColor: "#f8f8f2"
    },
    ".cm-selectionBackground, ::selection": {
        backgroundColor: "rgba(121, 192, 255, 0.2)"
    },
    "&.cm-focused .cm-selectionBackground": {
        backgroundColor: "rgba(121, 192, 255, 0.2)"
    },
    ".cm-activeLine": {
        backgroundColor: "rgba(255, 255, 255, 0.05)"
    },
    ".cm-gutters": {
        backgroundColor: "#1b1925",
        color: "#8b949e",
        border: "none"
    },
    ".cm-activeLineGutter": {
        backgroundColor: "rgba(255, 255, 255, 0.05)"
    },
    ".cm-foldPlaceholder": {
        backgroundColor: "#ff7b72",
        border: "none",
        color: "#f8f8f2"
    },
    ".cm-foldPlaceholder.cm-useImportsPlaceholder": {
        backgroundColor: "transparent",
        border: "none",
        padding: "0",
        margin: "0",
        color: "#8292a2",
        font: "inherit",
        cursor: "pointer"
    },
    ".cm-searchMatch": {
        backgroundColor: "rgba(121, 192, 255, 0.4)"
    },
    ".cm-searchMatch.cm-searchMatch-selected": {
        backgroundColor: "rgba(121, 192, 255, 0.6)"
    },
    ".cm-error": {
        backgroundColor: "rgba(255, 123, 114, 0.15)",
        borderLeft: "3px solid #ff7b72"
    },
    ".cm-tooltip.cm-tooltip-autocomplete": {
        backgroundColor: "#21212b",
        border: "2px solid #79c0ff",
        borderRadius: "8px",
        boxShadow: "0 8px 32px rgba(0, 0, 0, 0.5)",
        fontFamily: "'Geist Variable', system-ui",
        fontSize: "16px",
        padding: "6px"
    },
    ".cm-tooltip-autocomplete ul": {
        fontFamily: "inherit",
        maxHeight: "400px"
    },
    ".cm-tooltip-autocomplete ul li": {
        padding: "8px 14px",
        borderRadius: "5px",
        margin: "2px 0",
        color: "#f8f8f2",
        cursor: "pointer"
    },
    ".cm-tooltip-autocomplete ul li[aria-selected]": {
        background: "linear-gradient(90deg, #79c0ff 0%, #6bb0f0 100%)",
        color: "#0d1117",
        fontWeight: "600",
        boxShadow: "0 2px 8px rgba(121, 192, 255, 0.3)"
    },
    ".cm-completionLabel": {
        color: "inherit"
    },
    ".cm-completionDetail": {
        color: "#8b949e",
        fontSize: "12px",
        fontStyle: "italic",
        marginLeft: "16px"
    },
    ".cm-tooltip-autocomplete ul li[aria-selected] .cm-completionDetail": {
        color: "#0d1117",
        fontWeight: "500"
    },
    ".cm-completionIcon": {
        fontSize: "14px",
        width: "1em",
        lineHeight: "1",
        marginRight: "8px",
        textAlign: "center",
        paddingRight: "4px"
    },
    ".cm-completionIcon-function": { color: "#d2a8ff" },
    ".cm-completionIcon-class": { color: "#79c0ff" },
    ".cm-completionIcon-keyword": { color: "#ff7b72" },
    ".cm-completionIcon-variable": { color: "#f8f8f2" },
    ".cm-completionIcon-constant": { color: "#79c0ff" },
    ".cm-completionIcon-type": { color: "#79c0ff" },
    ".cm-completionIcon-namespace": { color: "#d2a8ff" },
    ".cm-tooltip.cm-completionInfo, .cm-tooltip.cm-tooltip-hover, .cm-tooltip.cm-flow-signature": {
        backgroundColor: "#1b1925",
        border: "1px solid rgba(255, 255, 255, 0.12)",
        borderRadius: "12px",
        boxShadow: "0 12px 32px rgba(0, 0, 0, 0.45)",
        color: "#f8f8f2",
        fontFamily: "'Geist Variable', system-ui",
        fontSize: "14px",
        maxWidth: "600px",
        maxHeight: "60vh",
        overflowY: "auto",
        padding: "14px 16px"
    },
    ".cm-completionInfo code, .cm-tooltip-hover code, .cm-flow-signature code": {
        backgroundColor: "rgba(255, 255, 255, 0.06)",
        padding: "2px 6px",
        borderRadius: "4px",
        fontFamily: "var(--code-font-family)",
        fontSize: "13px"
    },
    ".cm-flow-tooltip-code": { fontFamily: "var(--code-font-family)", fontSize: "13px", whiteSpace: "pre-wrap" },
    ".cm-flow-tooltip-heading": { color: "rgba(255, 255, 255, 0.5)", fontFamily: "var(--code-font-family)", fontSize: "12px", marginBottom: "6px" },
    ".cm-flow-tooltip-doc": { color: "rgba(255, 255, 255, 0.7)", fontSize: "13px", fontVariantLigatures: "none", marginTop: "12px", paddingTop: "12px", borderTop: "1px solid rgba(255, 255, 255, 0.08)", display: "flex", flexDirection: "column", gap: "10px" },
    ".cm-flow-tooltip-description": { whiteSpace: "pre-line", lineHeight: "1.5" },
    ".cm-flow-tooltip-badges": { display: "flex", gap: "6px", flexWrap: "wrap" },
    ".cm-flow-tooltip-badge": { display: "inline-block", padding: "1px 8px", marginRight: "6px", borderRadius: "999px", backgroundColor: "rgba(169, 156, 255, 0.15)", color: "#a99cff", fontFamily: "var(--code-font-family)", fontSize: "11px", lineHeight: "18px", verticalAlign: "1px" },
    ".cm-flow-tooltip-badge-deprecated": { backgroundColor: "rgba(255, 85, 71, 0.15)", color: "#ff8a7f" },
    ".cm-flow-tooltip-parameters": { display: "grid", gridTemplateColumns: "max-content 1fr", gap: "6px 14px", margin: "0", lineHeight: "1.5" },
    ".cm-flow-tooltip-parameters dt": { color: "#f8f8f2", fontFamily: "var(--code-font-family)", fontSize: "12.5px" },
    ".cm-flow-tooltip-parameters dd": { margin: "0" },
    ".cm-flow-tooltip-throws": { color: "rgba(255, 255, 255, 0.5)", fontSize: "12px" },
    ".cm-flow-active-parameter": { color: "#a99cff", fontWeight: "bold" },
    ".cm-flow-documentation-link": { color: "#a99cff", display: "inline-block", marginTop: "10px", fontSize: "13px", fontWeight: "500", textDecoration: "none" }
}, { dark: true })

export const flowHighlightStyle = HighlightStyle.define([
    { tag: t.keyword, color: "#ff7b72" },
    { tag: [t.name, t.deleted, t.character, t.propertyName, t.macroName], color: "#f8f8f2" },
    { tag: [t.function(t.variableName), t.labelName], color: "#d2a8ff" },
    { tag: [t.color, t.constant(t.name), t.standard(t.name)], color: "#79c0ff" },
    { tag: [t.definition(t.name), t.separator], color: "#f8f8f2" },
    { tag: [t.typeName, t.className, t.number, t.changed, t.annotation, t.modifier, t.self, t.namespace], color: "#79c0ff" },
    { tag: [t.operator, t.operatorKeyword, t.url, t.escape, t.regexp, t.link, t.special(t.string)], color: "#79c0ff" },
    { tag: [t.meta, t.comment], color: "#8292a2" },
    { tag: t.strong, fontWeight: "bold" },
    { tag: t.emphasis, fontStyle: "italic" },
    { tag: t.strikethrough, textDecoration: "line-through" },
    { tag: t.link, color: "#79c0ff", textDecoration: "underline" },
    { tag: t.heading, fontWeight: "bold", color: "#79c0ff" },
    { tag: [t.atom, t.bool, t.special(t.variableName)], color: "#79c0ff" },
    { tag: [t.processingInstruction, t.string, t.inserted], color: "#79c0ff" },
    { tag: t.invalid, color: "#f8f8f2", backgroundColor: "#ff7b72" }
])

export const flowThemeExtension = [
    flowTheme,
    syntaxHighlighting(flowHighlightStyle)
]

export const flowLightTheme = EditorView.theme({
    "& img": {
        margin: "0 !important",
        maxWidth: "none !important",
        borderRadius: "0 !important"
    },
    "& img.cm-widgetBuffer": {
        height: "1em !important"
    },
    "&": {
        backgroundColor: "#ffffff",
        color: "#1f2937",
        height: "100%"
    },
    ".cm-scroller": {
        fontFamily: "var(--code-font-family)"
    },
    ".cm-content": {
        fontSize: "var(--code-font-size)",
        lineHeight: "var(--code-line-height)",
        padding: "var(--code-padding-y) 0",
        caretColor: "#0f172a"
    },
    ".cm-line": {
        padding: "0 2px 0 var(--code-padding-x)"
    },
    ".cm-cursor, .cm-dropCursor": {
        borderLeftColor: "#0f172a"
    },
    ".cm-selectionBackground, ::selection": {
        backgroundColor: "rgba(99, 102, 241, 0.15)"
    },
    "&.cm-focused .cm-selectionBackground": {
        backgroundColor: "rgba(99, 102, 241, 0.18)"
    },
    ".cm-activeLine": {
        backgroundColor: "rgba(15, 23, 42, 0.04)"
    },
    ".cm-gutters": {
        backgroundColor: "#ffffff",
        color: "#94a3b8",
        border: "none"
    },
    ".cm-activeLineGutter": {
        backgroundColor: "rgba(15, 23, 42, 0.04)"
    },
    ".cm-foldPlaceholder": {
        backgroundColor: "#dd4a68",
        border: "none",
        color: "#ffffff"
    },
    ".cm-foldPlaceholder.cm-useImportsPlaceholder": {
        backgroundColor: "transparent",
        border: "none",
        padding: "0",
        margin: "0",
        color: "#708090",
        font: "inherit",
        cursor: "pointer"
    },
    ".cm-searchMatch": {
        backgroundColor: "rgba(7, 119, 170, 0.25)"
    },
    ".cm-searchMatch.cm-searchMatch-selected": {
        backgroundColor: "rgba(7, 119, 170, 0.45)"
    },
    ".cm-error": {
        backgroundColor: "rgba(221, 74, 104, 0.12)",
        borderLeft: "3px solid #dd4a68"
    },
    ".cm-tooltip.cm-tooltip-autocomplete": {
        backgroundColor: "#ffffff",
        border: "1px solid #cbd5e1",
        borderRadius: "8px",
        boxShadow: "0 8px 32px rgba(15, 23, 42, 0.12)",
        fontFamily: "'Geist Variable', system-ui",
        fontSize: "16px",
        padding: "6px"
    },
    ".cm-tooltip-autocomplete ul": {
        fontFamily: "inherit",
        maxHeight: "400px"
    },
    ".cm-tooltip-autocomplete ul li": {
        padding: "8px 14px",
        borderRadius: "5px",
        margin: "2px 0",
        color: "#1f2937",
        cursor: "pointer"
    },
    ".cm-tooltip-autocomplete ul li[aria-selected]": {
        background: "linear-gradient(90deg, #07a 0%, #0991c2 100%)",
        color: "#ffffff",
        fontWeight: "600"
    },
    ".cm-completionLabel": {
        color: "inherit"
    },
    ".cm-completionDetail": {
        color: "#64748b",
        fontSize: "12px",
        fontStyle: "italic",
        marginLeft: "16px"
    },
    ".cm-tooltip-autocomplete ul li[aria-selected] .cm-completionDetail": {
        color: "#e0f2fe",
        fontWeight: "500"
    },
    ".cm-completionIcon": {
        fontSize: "14px",
        width: "1em",
        lineHeight: "1",
        marginRight: "8px",
        textAlign: "center",
        paddingRight: "4px"
    },
    ".cm-completionIcon-function": { color: "#dd4a68" },
    ".cm-completionIcon-class": { color: "#07a" },
    ".cm-completionIcon-keyword": { color: "#07a" },
    ".cm-completionIcon-variable": { color: "#1f2937" },
    ".cm-completionIcon-constant": { color: "#905" },
    ".cm-completionIcon-type": { color: "#07a" },
    ".cm-completionIcon-namespace": { color: "#dd4a68" },
    ".cm-tooltip.cm-completionInfo, .cm-tooltip.cm-tooltip-hover, .cm-tooltip.cm-flow-signature": {
        backgroundColor: "#ffffff",
        border: "1px solid #e2e8f0",
        borderRadius: "12px",
        boxShadow: "0 12px 32px rgba(15, 23, 42, 0.12)",
        color: "#1f2937",
        fontFamily: "'Geist Variable', system-ui",
        fontSize: "14px",
        maxWidth: "600px",
        maxHeight: "60vh",
        overflowY: "auto",
        padding: "14px 16px"
    },
    ".cm-completionInfo code, .cm-tooltip-hover code, .cm-flow-signature code": {
        backgroundColor: "#f5f3ff",
        padding: "2px 6px",
        borderRadius: "4px",
        fontFamily: "var(--code-font-family)",
        fontSize: "13px"
    },
    ".cm-flow-tooltip-code": { fontFamily: "var(--code-font-family)", fontSize: "13px", whiteSpace: "pre-wrap" },
    ".cm-flow-tooltip-heading": { color: "#64748b", fontFamily: "var(--code-font-family)", fontSize: "12px", marginBottom: "6px" },
    ".cm-flow-tooltip-doc": { color: "#475569", fontSize: "13px", fontVariantLigatures: "none", marginTop: "12px", paddingTop: "12px", borderTop: "1px solid #f1f5f9", display: "flex", flexDirection: "column", gap: "10px" },
    ".cm-flow-tooltip-description": { whiteSpace: "pre-line", lineHeight: "1.5" },
    ".cm-flow-tooltip-badges": { display: "flex", gap: "6px", flexWrap: "wrap" },
    ".cm-flow-tooltip-badge": { display: "inline-block", padding: "1px 8px", marginRight: "6px", borderRadius: "999px", backgroundColor: "#f5f3ff", color: "#5945d8", fontFamily: "var(--code-font-family)", fontSize: "11px", lineHeight: "18px", verticalAlign: "1px" },
    ".cm-flow-tooltip-badge-deprecated": { backgroundColor: "#fef2f2", color: "#B33D32" },
    ".cm-flow-tooltip-parameters": { display: "grid", gridTemplateColumns: "max-content 1fr", gap: "6px 14px", margin: "0", lineHeight: "1.5" },
    ".cm-flow-tooltip-parameters dt": { color: "#1f2937", fontFamily: "var(--code-font-family)", fontSize: "12.5px" },
    ".cm-flow-tooltip-parameters dd": { margin: "0" },
    ".cm-flow-tooltip-throws": { color: "#64748b", fontSize: "12px" },
    ".cm-flow-active-parameter": { color: "#5945d8", fontWeight: "bold" },
    ".cm-flow-documentation-link": { color: "#5945d8", display: "inline-block", marginTop: "10px", fontSize: "13px", fontWeight: "500", textDecoration: "none" }
}, { dark: false })

export const flowLightHighlightStyle = HighlightStyle.define([
    { tag: t.keyword, color: "#07a" },
    { tag: [t.name, t.deleted, t.character, t.propertyName, t.macroName], color: "#1f2937" },
    { tag: [t.function(t.variableName), t.labelName], color: "#dd4a68" },
    { tag: [t.color, t.constant(t.name), t.standard(t.name)], color: "#905" },
    { tag: [t.definition(t.name), t.separator], color: "#1f2937" },
    { tag: [t.typeName, t.className, t.number, t.changed, t.annotation, t.modifier, t.self, t.namespace], color: "#905" },
    { tag: [t.operator, t.operatorKeyword, t.url, t.escape, t.regexp, t.link, t.special(t.string)], color: "#9a6e3a" },
    { tag: [t.meta, t.comment], color: "#708090" },
    { tag: t.strong, fontWeight: "bold" },
    { tag: t.emphasis, fontStyle: "italic" },
    { tag: t.strikethrough, textDecoration: "line-through" },
    { tag: t.link, color: "#07a", textDecoration: "underline" },
    { tag: t.heading, fontWeight: "bold", color: "#07a" },
    { tag: [t.atom, t.bool, t.special(t.variableName)], color: "#905" },
    { tag: [t.processingInstruction, t.string, t.inserted], color: "#690" },
    { tag: t.invalid, color: "#ffffff", backgroundColor: "#dd4a68" }
])

export const flowLightThemeExtension = [
    flowLightTheme,
    syntaxHighlighting(flowLightHighlightStyle)
]
