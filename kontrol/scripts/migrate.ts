import { promises as fs } from 'node:fs'
import path from 'node:path'
import { FileMigrationProvider, Migrator } from 'kysely/migration'
import { getDb } from '../lib/core/db.ts'

const db = getDb()
const migrator = new Migrator({
  db,
  provider: new FileMigrationProvider({
    fs,
    path,
    migrationFolder: path.join(import.meta.dirname, '..', 'migrations'),
  }),
})

const { error, results } = await migrator.migrateToLatest()
for (const result of results ?? []) {
  console.log(`${result.status}: ${result.migrationName}`)
}
await db.destroy()
if (error) {
  console.error(error)
  process.exit(1)
}
