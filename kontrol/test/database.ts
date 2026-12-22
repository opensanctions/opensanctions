import { promises as fs } from 'node:fs'
import path from 'node:path'
import { Kysely, PostgresDialect } from 'kysely'
import { FileMigrationProvider, Migrator } from 'kysely/migration'
import { Client, Pool } from 'pg'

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

/** Create an empty database on the test server and return its URL. */
export async function createDatabase(name: string): Promise<string> {
  await onServer(`CREATE DATABASE ${name}`)
  const url = new URL(SERVER_URL)
  url.pathname = `/${name}`
  return url.href
}

export function dropDatabase(name: string): Promise<void> {
  return onServer(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`)
}

/** Open a database without table types, for migrating and for seeding it in an older shape. */
export function connect(url: string): Kysely<any> {
  return new Kysely({ dialect: new PostgresDialect({ pool: new Pool({ connectionString: url }) }) })
}

/** Run the migrations up to the named one, or all of them. */
export async function migrate(db: Kysely<any>, upTo?: string): Promise<void> {
  const migrator = new Migrator({
    db,
    provider: new FileMigrationProvider({ fs, path, migrationFolder: path.join(import.meta.dirname, '..', 'migrations') }),
  })
  const { error } = await (upTo ? migrator.migrateTo(upTo) : migrator.migrateToLatest())
  if (error) throw error
}
