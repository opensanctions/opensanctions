import { getDb } from '../lib/core/db.ts'
import { migrate } from '../lib/core/migrate.ts'

const db = getDb()
try {
  for (const name of await migrate(db)) console.log(`Success: ${name}`)
} catch (error) {
  console.error(error)
  process.exitCode = 1
} finally {
  await db.destroy()
}
