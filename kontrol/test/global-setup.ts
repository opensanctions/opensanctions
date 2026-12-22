import type { TestProject } from 'vitest/node'
import { connect, createDatabase, dropDatabase, migrate } from './database.ts'

declare module 'vitest' {
  export interface ProvidedContext {
    databaseUrl: string
  }
}

/** Create a database for this run on the test server, migrate it from empty, and drop it afterwards. */
export default async function setup(project: TestProject): Promise<() => Promise<void>> {
  const name = `kontrol_test_${process.pid}`
  const url = await createDatabase(name)
  const db = connect(url)
  try {
    await migrate(db)
  } catch (error) {
    await db.destroy()
    await dropDatabase(name)
    throw error
  }
  await db.destroy()
  project.provide('databaseUrl', url)
  return () => dropDatabase(name)
}
