import { cloneGosplan } from '../lib/clone.ts'

const args = process.argv.slice(2)
const replace = args.includes('--replace')
const [sourceUrl, targetUrl] = args.filter((a) => !a.startsWith('--'))
if (!sourceUrl || !targetUrl) {
  console.error(
    'Usage: npm run clone -- <gosplan database url> <kontrol database url> [--replace]\n' +
      'Replaces everything in the kontrol database with a copy of gosplan, migrated; accounts kontrol already\n' +
      'had there keep their roles and secrets. The gosplan database is only read.',
  )
  process.exit(1)
}
try {
  const { copied, carried } = await cloneGosplan(sourceUrl, targetUrl, { replace })
  for (const [table, rows] of Object.entries(copied)) console.log(`${table}: ${rows}`)
  console.log(`accounts carried over: ${carried}`)
} catch (error) {
  console.error(error instanceof Error ? error.message : error)
  process.exitCode = 1
}
