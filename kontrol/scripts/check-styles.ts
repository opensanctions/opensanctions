import { readFileSync, readdirSync } from 'node:fs'
import path from 'node:path'

// Values belong in styles/variables.scss as named tokens; everywhere else they
// must come from a token or mixin. A line ending in `// literal: <reason>` is
// an accepted exception.
const root = path.join(import.meta.dirname, '..')
const ALLOWED = new Set(['100%', '100vh'])
const CSS_RULES: [string, RegExp][] = [
  ['hex colour', /#[0-9a-fA-F]{3,8}\b/g],
  ['length', /(?<![\w$.-])\d*\.?\d+(?:px|rem|em|vh|vw|%)(?![\w])/g],
  ['numeric font-weight', /font-weight:\s*\d+/g],
  ['colour function', /\b(?:rgba?|hsla?)\(/g],
  ['spacer arithmetic', /\$spacer\s*[*/]/g],
]
const STYLE_PROP = /style=\{\{(.*?)\}\}/g
const STYLE_RULES: [string, RegExp][] = [
  ['hex colour', /#[0-9a-fA-F]{3,8}\b/g],
  ['length', /(?<![\w$.-])\d*\.?\d+(?:px|rem|em|vh|vw|%)(?![\w])/g],
  ['number', /:\s*-?\d+(?:\.\d+)?\b(?!\s*(?:px|rem|em))/g],
]

function files(dir: string, ext: string): string[] {
  return readdirSync(path.join(root, dir), { recursive: true, encoding: 'utf8' })
    .filter((f) => f.endsWith(ext))
    .map((f) => path.join(dir, f))
}

function scan(line: string, rules: [string, RegExp][]): string[] {
  return rules.flatMap(([label, rule]) =>
    [...line.matchAll(rule)].map((m) => m[0]).filter((v) => !ALLOWED.has(v)).map((v) => `${label} ${v}`),
  )
}

const problems: string[] = []
const stylesheets = files('styles', '.scss').filter((f) => path.basename(f) !== 'variables.scss')
for (const file of stylesheets) {
  readFileSync(path.join(root, file), 'utf8')
    .split('\n')
    .forEach((line, i) => {
      const code = line.trim()
      if (code.includes('// literal:') || code.startsWith('//') || code.startsWith('@import') || code.startsWith('src:')) {
        return
      }
      for (const hit of scan(code.replace(/\/\/.*$/, ''), CSS_RULES)) problems.push(`${file}:${i + 1}: ${hit}`)
    })
}
for (const file of [...files('app', '.tsx'), ...files('components', '.tsx')]) {
  readFileSync(path.join(root, file), 'utf8')
    .split('\n')
    .forEach((line, i) => {
      for (const [, style] of line.matchAll(STYLE_PROP)) {
        for (const hit of scan(style, STYLE_RULES)) problems.push(`${file}:${i + 1}: ${hit} in style prop`)
      }
    })
}

for (const problem of problems) console.log(problem)
if (problems.length > 0) process.exit(1)
console.log(`${stylesheets.length} stylesheets use only tokens`)
