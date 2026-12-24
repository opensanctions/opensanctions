import { readFileSync, readdirSync } from 'node:fs'
import path from 'node:path'
import { operations } from '../lib/operations.ts'

const root = path.join(import.meta.dirname, '..')
// Routes that answer without an account and so are no operation: nothing may join this list without a reason.
const OPEN = new Set(['/api/healthz'])
const routes = new Set<string>()
const mismatched: string[] = []
const byId = new Map(operations.map((op) => [op.operationId, op]))
if (byId.size !== operations.length) throw new Error('Two operations share an id')
for (const file of readdirSync(path.join(root, 'app', 'api'), { recursive: true, encoding: 'utf8' })) {
  if (path.basename(file) !== 'route.ts') continue
  const route = '/api/' + path.dirname(file).split(path.sep).join('/').replace(/\[(\w+)\]/g, '{$1}')
  if (OPEN.has(route)) continue
  const source = readFileSync(path.join(root, 'app', 'api', file), 'utf8')
  for (const match of source.matchAll(/export (?:async function|const) (GET|POST|PUT|PATCH|DELETE)\b(?: = endpoint\(ops\.(\w+),)?/g)) {
    routes.add(`${match[1]} ${route}`)
    // A handler takes its permission from the entry it passes, so that must be the entry of its own path.
    const op = byId.get(match[2])
    if (!op || `${op.method.toUpperCase()} ${op.path}` !== `${match[1]} ${route}`) {
      mismatched.push(`${match[1]} ${route} is not wrapped in endpoint() with its own operation, but ${match[2] ?? 'none'}`)
    }
    // An operation has one name: the lib function a handler calls carries the operation's id.
    const handler = source.slice(match.index).split(/^export /m)[1]
    if (op && !new RegExp(`\\b${op.operationId}\\(`).test(handler)) {
      mismatched.push(`${match[1]} ${route} does not call ${op.operationId}()`)
    }
  }
}
const documented = new Set(operations.map((op) => `${op.method.toUpperCase()} ${op.path}`))

const missing = [...routes].filter((r) => !documented.has(r)).sort()
const stale = [...documented].filter((r) => !routes.has(r)).sort()
for (const r of missing) console.log(`not in the OpenAPI operations: ${r}`)
for (const r of stale) console.log(`no route for OpenAPI operation: ${r}`)
for (const r of mismatched.sort()) console.log(r)
if (missing.length > 0 || stale.length > 0 || mismatched.length > 0) process.exit(1)
console.log(`${routes.size} operations match the routes`)
