import { promises as fs } from 'node:fs'
import path from 'node:path'
import { Kysely, PostgresDialect } from 'kysely'
import { FileMigrationProvider, Migrator } from 'kysely/migration'
import { Client, Pool } from 'pg'
import type { TestProject } from 'vitest/node'

declare module 'vitest' {
  export interface ProvidedContext {
    databaseUrl: string
  }
}

const SERVER_URL = process.env.KONTROL_TEST_DATABASE_URL || 'postgresql://localhost/postgres'

async function onServer(statement: string): Promise<void> {
  const client = new Client({ connectionString: SERVER_URL })
  await client.connect()
  try {
    await client.query(statement)
  } finally {
    await client.end()
  }
}

/** Create a database for this run on the test server, migrate it from empty, and drop it afterwards. */
export default async function setup(project: TestProject): Promise<() => Promise<void>> {
  const name = `kontrol_test_${process.pid}`
  await onServer(`CREATE DATABASE ${name}`)
  const url = new URL(SERVER_URL)
  url.pathname = `/${name}`
  const db = new Kysely<unknown>({ dialect: new PostgresDialect({ pool: new Pool({ connectionString: url.href }) }) })
  const migrator = new Migrator({
    db,
    provider: new FileMigrationProvider({ fs, path, migrationFolder: path.join(import.meta.dirname, '..', 'migrations') }),
  })
  const { error } = await migrator.migrateToLatest()
  await db.destroy()
  if (error) {
    await onServer(`DROP DATABASE ${name}`)
    throw error
  }
  project.provide('databaseUrl', url.href)
  return () => onServer(`DROP DATABASE ${name} WITH (FORCE)`)
}
