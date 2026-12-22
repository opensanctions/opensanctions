import { readFileSync } from 'node:fs'
import path from 'node:path'
import { sql } from 'kysely'
import type { TestProject } from 'vitest/node'
import { connect, createDatabase, dropDatabase, migrate } from './database.ts'

declare module 'vitest' {
  export interface ProvidedContext {
    databaseUrl: string
  }
}

/**
 * Create a database for this run on the test server, migrate it from empty, and drop it afterwards.
 *
 * It also stands in for zavod's database, so it gets the tables of zavod's that kontrol uses.
 */
export default async function setup(project: TestProject): Promise<() => Promise<void>> {
  const name = `kontrol_test_${process.pid}`
  const url = await createDatabase(name)
  const db = connect(url)
  try {
    await migrate(db)
    await sql.raw(readFileSync(path.join(import.meta.dirname, 'zavod.sql'), 'utf8')).execute(db)
  } catch (error) {
    await db.destroy()
    await dropDatabase(name)
    throw error
  }
  await db.destroy()
  project.provide('databaseUrl', url)
  return () => dropDatabase(name)
}
