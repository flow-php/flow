const EXACT = 0
const PREFIX = 1
const BOUNDARY = 2
const WORDS = 3
const SUBSEQUENCE = 4

const KIND_ORDER = { fn: 0, class: 1, method: 2 }

// A short query is a subsequence of too many names (read in commit_prepared), so it matches by exact, prefix and boundary only.
const MIN_SUBSEQUENCE_LENGTH = 5

// Task words that name a Flow verb or storage differently: drop_duplicates, from_json, to_json, to_dbal_table_insert, postgresql_context.
const QUERY_SYNONYMS = {
    remove: ["drop"],
    delete: ["drop"],
    read: ["from"],
    write: ["to"],
    database: ["dbal", "postgresql"],
}

// Question words carry no name; "to" stays when it opens the query (to json).
const QUERY_FILLERS = new Set(["how", "do", "i", "a", "an", "the", "to"])

const isPublicContract = (symbol) =>
    symbol.namespace === "Flow\\ETL\\API"
    || symbol.namespace.startsWith("Flow\\ETL\\API\\")
    || (symbol.namespace === "Flow\\ETL" && (symbol.kind === "class" ? symbol.name : symbol.owner) === "Flow")

function keysOf(symbol) {
    return symbol.owner ? [symbol.name, `${symbol.owner}::${symbol.name}`] : [symbol.name]
}

function boundaries(key) {
    const starts = []

    for (let index = 1; index < key.length; index++) {
        const previous = key[index - 1]
        const current = key[index]
        const afterSeparator = previous === "_" || previous === ":"
        const camelStart = /[A-Z]/.test(current) && /[a-z0-9]/.test(previous)

        if ((afterSeparator && current !== "_" && current !== ":") || camelStart) starts.push(index)
    }

    return starts
}

// A scattered subsequence (withEntry in withAggregationTemporality) is noise, so the matched span stays short.
function isSubsequence(query, key) {
    let position = 0
    let start = -1

    for (let index = 0; index < key.length; index++) {
        if (key[index] !== query[position]) continue
        if (position === 0) start = index
        position++
        if (position === query.length) return index - start + 1 <= query.length * 1.5
    }

    return false
}

function words(name) {
    return name.replace(/([a-z0-9])([A-Z])/g, "$1_$2").toLowerCase().split("_").filter(Boolean)
}

function nameMatch(query, symbol) {
    let best = null

    for (const key of keysOf(symbol)) {
        const lower = key.toLowerCase()
        let tier = null

        if (lower === query) tier = EXACT
        else if (lower.startsWith(query)) tier = PREFIX
        else if (boundaries(key).some((start) => lower.startsWith(query, start))) tier = BOUNDARY
        else if (query.length >= MIN_SUBSEQUENCE_LENGTH && isSubsequence(query, lower)) tier = SUBSEQUENCE

        if (tier !== null && (best === null || tier < best)) best = tier
    }

    return best === null ? null : { tier: best, detail: 0 }
}

function queryWordsOf(parts) {
    const kept = parts.filter((word, index) => index === 0 || !QUERY_FILLERS.has(word))

    return new Set([...kept, ...kept.flatMap((word) => QUERY_SYNONYMS[word] ?? [])])
}

function wordsMatch(queryWords, symbol) {
    const nameWords = words(symbol.name)

    if (nameWords.length === 0 || !nameWords.every((word) => queryWords.has(word))) return null
    if (nameWords.length === 1 && !symbol.owner) return null

    return { tier: WORDS, detail: -new Set(nameWords).size }
}

function qualifiedMatch(ownerQuery, memberQuery, symbol, ownerPrefix = true) {
    if (!symbol.owner) return null

    const owner = symbol.owner.toLowerCase()

    if (ownerPrefix ? !owner.startsWith(ownerQuery) : owner !== ownerQuery) return null

    const member = memberQuery === "" ? { tier: PREFIX } : nameMatch(memberQuery, { name: symbol.name })

    if (member === null) return null

    return { tier: Math.max(member.tier, owner === ownerQuery ? EXACT : PREFIX), detail: 0 }
}

function namespaceMatch(querySegments, symbol) {
    if (symbol.kind !== "class") return null

    const segments = [...symbol.namespace.split("\\").filter(Boolean), symbol.name].map((segment) => segment.toLowerCase())

    if (segments.at(-1) !== querySegments.at(-1)) return null

    let position = 0

    for (const segment of segments) {
        if (segment === querySegments[position]) position++
    }

    if (position !== querySegments.length) return null

    const skipped = segments.length - querySegments.length

    return { tier: skipped === 0 ? EXACT : PREFIX, detail: skipped }
}

function matcherFor(query) {
    const lower = query.trim().toLowerCase()

    if (lower.includes("\\")) {
        const segments = lower.split("\\").filter(Boolean)

        return (symbol) => namespaceMatch(segments, symbol)
    }

    if (lower.includes("::")) {
        const [ownerQuery, memberQuery] = lower.split("::", 2).map((part) => part.trim())

        return (symbol) => qualifiedMatch(ownerQuery, memberQuery, symbol)
    }

    if (/\s/.test(lower)) {
        const parts = lower.split(/\s+/)
        const queryWords = queryWordsOf(parts)

        return (symbol) => nameMatch(lower, symbol)
            ?? (parts.length === 2 ? qualifiedMatch(parts[0], parts[1], symbol, false) : null)
            ?? wordsMatch(queryWords, symbol)
    }

    return (symbol) => nameMatch(lower, symbol)
}

function compare(a, b) {
    return a.match.tier - b.match.tier
        || a.match.detail - b.match.detail
        || Number(isPublicContract(b.symbol)) - Number(isPublicContract(a.symbol))
        || KIND_ORDER[a.symbol.kind] - KIND_ORDER[b.symbol.kind]
        || a.symbol.name.length - b.symbol.name.length
        || a.symbol.namespace.localeCompare(b.symbol.namespace)
        || (a.symbol.owner ?? "").localeCompare(b.symbol.owner ?? "")
}

export function rankSymbols(query, symbols, limit) {
    if (query.trim() === "") return []

    const match = matcherFor(query)
    const ranked = []

    for (const symbol of symbols) {
        const result = match(symbol)

        if (result !== null) ranked.push({ symbol, match: result })
    }

    return ranked.sort(compare).slice(0, limit).map((entry) => entry.symbol)
}
