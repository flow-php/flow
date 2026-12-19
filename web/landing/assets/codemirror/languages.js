const legacy = async (load) => {
    const { StreamLanguage } = await import('@codemirror/language')

    return StreamLanguage.define(await load())
}

const shell = () => legacy(async () => (await import('@codemirror/legacy-modes/mode/shell')).shell)
const yaml = () => legacy(async () => (await import('@codemirror/legacy-modes/mode/yaml')).yaml)
const html = async () => (await import('@codemirror/lang-html')).html()
const javascript = async () => (await import('@codemirror/lang-javascript')).javascript()

const loaders = {
    php: async (source) => (await import('@codemirror/lang-php')).php({ plain: !source.trimStart().startsWith('<?php') }),
    json: async () => (await import('@codemirror/lang-json')).json(),
    xml: async () => (await import('@codemirror/lang-xml')).xml(),
    html,
    twig: html,
    js: javascript,
    javascript,
    bash: shell,
    shell,
    sh: shell,
    console: shell,
    yaml,
    neon: yaml,
    toml: () => legacy(async () => (await import('@codemirror/legacy-modes/mode/toml')).toml),
    ini: () => legacy(async () => (await import('@codemirror/legacy-modes/mode/properties')).properties),
    sql: () => legacy(async () => (await import('@codemirror/legacy-modes/mode/sql')).standardSQL),
}

export const languageExtension = async (name, source) => loaders[name] ? loaders[name](source) : []
