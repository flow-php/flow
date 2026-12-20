export function shortClassName(fqn) {
    return fqn.split("\\").pop()
}

export function parameterText(parameter) {
    const type = parameter.type ? `${parameter.type} ` : ""
    const variadic = parameter.variadic ? "..." : ""
    const value = parameter.default !== undefined ? ` = ${parameter.default.replace(/^new \\?(?:\w+\\)+/, "new ")}` : ""

    return `${type}${variadic}$${parameter.name}${value}`
}
