import { existsSync, readFileSync, readdirSync } from 'node:fs'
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

// What the browser must never be sent: the settings read from the environment, and the databases.
const SERVER_ONLY = ['lib/core/settings.ts', 'lib/core/db.ts', 'lib/core/zavod.ts']
const root = path.join(import.meta.dirname, '..')

function resolveImport(from: string, spec: string): string | null {
  if (!spec.startsWith('.') && !spec.startsWith('@/')) return null
  const base = spec.startsWith('@/') ? spec.slice(2) : path.join(path.dirname(from), spec)
  return ['', '.ts', '.tsx'].map((ext) => base + ext).find((file) => /\.tsx?$/.test(file) && existsSync(path.join(root, file))) ?? null
}

// Follow what a client component imports at run time; a 'use server' file is called, not bundled, so it ends a path.
function serverPath(file: string, seen: Set<string>): string[] | null {
  if (SERVER_ONLY.includes(file)) return [file]
  if (seen.has(file)) return null
  seen.add(file)
  const source = readFileSync(path.join(root, file), 'utf8')
  if (/^['"]use server['"]/m.test(source)) return null
  for (const match of source.matchAll(/^(?:import|export) (?!type\b)[^'\n]*from '([^']+)'/gm)) {
    const target = resolveImport(file, match[1])
    const found = target && serverPath(target, seen)
    if (found) return [file, ...found]
  }
  return null
}

for (const dir of ['app', 'components']) {
  for (const name of readdirSync(path.join(root, dir), { recursive: true, encoding: 'utf8' })) {
    const file = path.join(dir, name)
    if (!/\.tsx?$/.test(file) || !/^['"]use client['"]/m.test(readFileSync(path.join(root, file), 'utf8'))) continue
    const found = serverPath(file, new Set())
    if (found) problems.push(`client component reaches server code: ${found.join(' -> ')}`)
  }
}

for (const problem of problems) console.log(problem)
if (problems.length > 0) process.exit(1)
console.log('areas import only what they may')
