import { readFileSync, readdirSync } from 'node:fs'
import path from 'node:path'

// Values belong in the token files as named tokens; everywhere else they must
// come from a token or mixin. A line ending in `// literal: <reason>` is an
// accepted exception.
const root = path.join(import.meta.dirname, '..')
const TOKEN_FILES = new Set(['_palette.scss', '_fonts.scss', '_units.scss', 'variables.scss'])
const ALLOWED = new Set(['100%', '100vh'])
const LITERAL = '// literal:'
const HEX = /(?<![&\w])#[0-9a-fA-F]{3,8}\b/g
// A leading minus is part of the length: `-1rem` is as literal as `1rem`.
const LENGTH = /(?<![\w$.-])-?\d*\.?\d+(?:px|rem|em|vh|vw|%)(?![\w])/g
const CSS_RULES: [string, RegExp][] = [
  ['hex colour', HEX],
  ['length', LENGTH],
  ['numeric font-weight', /font-weight:\s*\d+/g],
  ['colour function', /\b(?:rgba?|hsla?)\(/g],
  ['spacer arithmetic', /\$spacer\s*[*/]/g],
]
const STYLE_PROP = /style=\{\{([\s\S]*?)\}\}/g
const STYLE_RULES: [string, RegExp][] = [
  ['hex colour', HEX],
  ['length', LENGTH],
  ['number', /:\s*-?\d+(?:\.\d+)?\b(?!\s*(?:px|rem|em))/g],
]

function files(dir: string, ext: string): string[] {
  return readdirSync(path.join(root, dir), { recursive: true, encoding: 'utf8' })
    .filter((f) => f.endsWith(ext) && !f.includes('.test.'))
    .map((f) => path.join(dir, f))
}

function scan(line: string, rules: [string, RegExp][]): string[] {
  return rules.flatMap(([label, rule]) =>
    [...line.matchAll(rule)].map((m) => m[0]).filter((v) => !ALLOWED.has(v)).map((v) => `${label} ${v}`),
  )
}

const problems = new Set<string>()
const stylesheets = files('styles', '.scss').filter((f) => !TOKEN_FILES.has(path.basename(f)))
for (const file of stylesheets) {
  readFileSync(path.join(root, file), 'utf8')
    .split('\n')
    .forEach((line, i) => {
      const code = line.trim()
      if (code.includes(LITERAL) || code.startsWith('//') || code.startsWith('@import') || code.startsWith('src:')) {
        return
      }
      for (const hit of scan(code.replace(/\/\/.*$/, ''), CSS_RULES)) problems.add(`${file}:${i + 1}: ${hit}`)
    })
}

// A colour or length in a component is as literal as one in a stylesheet.
const scripts = [...files('app', '.tsx'), ...files('components', '.tsx')]
for (const file of scripts) {
  const source = readFileSync(path.join(root, file), 'utf8')
  const lines = source.split('\n')
  lines.forEach((line, i) => {
    if (line.includes(LITERAL)) return
    for (const hit of scan(line, [['hex colour', HEX]])) problems.add(`${file}:${i + 1}: ${hit}`)
  })
  for (const match of source.matchAll(STYLE_PROP)) {
    const first = source.slice(0, match.index).split('\n').length - 1
    match[1].split('\n').forEach((part, offset) => {
      if (lines[first + offset].includes(LITERAL)) return
      for (const hit of scan(part, STYLE_RULES)) problems.add(`${file}:${first + offset + 1}: ${hit} in style prop`)
    })
  }
}

for (const problem of problems) console.log(problem)
if (problems.size > 0) process.exit(1)
console.log(`${stylesheets.length} stylesheets and ${scripts.length} components use only tokens`)
