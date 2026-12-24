import { readFileSync, readdirSync } from 'node:fs'
import path from 'node:path'

// The pages that are open to every signed-in account: the redirect home, and the account's own page.
const OPEN_PAGES = new Set(['page.tsx', path.join('account', 'page.tsx')])

const root = path.join(import.meta.dirname, '..')
const app = path.join(root, 'app')
const problems: string[] = []
for (const file of readdirSync(app, { recursive: true, encoding: 'utf8' })) {
  const source = () => readFileSync(path.join(app, file), 'utf8')
  if (path.basename(file) === 'page.tsx' && !OPEN_PAGES.has(file) && !/\bpageAccess\(/.test(source())) {
    problems.push(`app/${file} does not open through pageAccess()`)
  }
}

// Every export of a 'use server' file can be called by any browser, whatever the UI shows or the file is called.
for (const dir of ['app', 'components', 'lib']) {
  for (const file of readdirSync(path.join(root, dir), { recursive: true, encoding: 'utf8' })) {
    if (!/\.tsx?$/.test(file)) continue
    const source = readFileSync(path.join(root, dir, file), 'utf8')
    if (!/^['"]use server['"]/m.test(source)) continue
    const [, ...actions] = source.split(/^export (?:async )?function (\w+)/m)
    for (let i = 0; i < actions.length; i += 2) {
      if (!/\b(?:act|ask)\(ops\.\w+,/.test(actions[i + 1])) {
        problems.push(`${dir}/${file}: ${actions[i]} does not run through act() or ask() with an operation`)
      }
    }
  }
}

for (const problem of problems) console.log(problem)
if (problems.length > 0) process.exit(1)
console.log('every page and server action checks a permission')
