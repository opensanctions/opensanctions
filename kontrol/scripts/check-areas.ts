import { readFileSync, readdirSync } from 'node:fs'
import path from 'node:path'

// What each directory under lib/ may import from, besides itself. An area missing here may import core and datasets.
const ALLOWED: Record<string, string[]> = {
  core: [],
  datasets: ['core'],
  positions: ['core'],
  reviews: ['core'],
  resolver: ['core'],
  // Not an area of lib: the parts of the accounts screen, which manages what core owns.
  accounts: ['core'],
}
const DEFAULT = ['core', 'datasets']

const lib = path.join(import.meta.dirname, '..', 'lib')
const problems: string[] = []
for (const file of readdirSync(lib, { recursive: true, encoding: 'utf8' })) {
  if (!/\.tsx?$/.test(file)) continue
  const [area, ...rest] = file.split(path.sep)
  // Files directly in lib/ compose the areas and may import any of them.
  if (rest.length === 0) continue
  const allowed = new Set([area, ...(ALLOWED[area] ?? DEFAULT)])
  const source = readFileSync(path.join(lib, file), 'utf8')
  for (const match of source.matchAll(/from '(\.{1,2}\/[^']+|@\/lib\/[^']+)'/g)) {
    const target = match[1].startsWith('@/lib/')
      ? match[1].slice('@/lib/'.length)
      : path.relative(lib, path.resolve(lib, path.dirname(file), match[1]))
    const imported = target.split(path.sep)[0]
    if (target.startsWith('..') || !target.includes(path.sep)) continue
    if (!allowed.has(imported)) problems.push(`lib/${file} imports from lib/${imported}`)
  }
}
// Components follow the areas: one directly in components/ is shared and imports only core;
// one in components/<area>/ imports what that area may.
const components = path.join(import.meta.dirname, '..', 'components')
for (const file of readdirSync(components, { recursive: true, encoding: 'utf8' })) {
  if (!/\.tsx?$/.test(file)) continue
  const parts = file.split(path.sep)
  const area = parts.length > 1 ? parts[0] : 'core'
  const allowed = new Set([area, ...(ALLOWED[area] ?? DEFAULT)])
  const source = readFileSync(path.join(components, file), 'utf8')
  for (const match of source.matchAll(/from '@\/lib\/([^/']+)\//g)) {
    if (!allowed.has(match[1])) problems.push(`components/${file} imports from lib/${match[1]}`)
  }
}

for (const problem of problems) console.log(problem)
if (problems.length > 0) process.exit(1)
console.log('areas import only what they may')
