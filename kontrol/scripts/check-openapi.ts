import { readFileSync, readdirSync } from 'node:fs'
import path from 'node:path'
import { operations } from '../lib/operations.ts'

const root = path.join(import.meta.dirname, '..')
const routes = new Set<string>()
for (const file of readdirSync(path.join(root, 'app', 'api'), { recursive: true, encoding: 'utf8' })) {
  if (path.basename(file) !== 'route.ts') continue
  const route = '/api/' + path.dirname(file).split(path.sep).join('/').replace(/\[(\w+)\]/g, '{$1}')
  const source = readFileSync(path.join(root, 'app', 'api', file), 'utf8')
  for (const match of source.matchAll(/export (?:async function|const) (GET|POST|PUT|PATCH|DELETE)\b/g)) {
    routes.add(`${match[1]} ${route}`)
  }
}
const documented = new Set(operations.map((op) => `${op.method.toUpperCase()} ${op.path}`))

const missing = [...routes].filter((r) => !documented.has(r)).sort()
const stale = [...documented].filter((r) => !routes.has(r)).sort()
for (const r of missing) console.log(`not in the OpenAPI operations: ${r}`)
for (const r of stale) console.log(`no route for OpenAPI operation: ${r}`)
if (missing.length > 0 || stale.length > 0) process.exit(1)
console.log(`${routes.size} operations match the routes`)
