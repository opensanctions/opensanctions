import { sql } from 'kysely'
import { afterEach, expect, test } from 'vitest'
import { db } from '../../test/fixtures.ts'
import { closeZavodDb, getZavodDb } from './zavod.ts'
import type { ZavodTable } from './zavod.ts'

const uri = process.env.ZAVOD_DATABASE_URI

afterEach(async () => {
  process.env.ZAVOD_DATABASE_URI = uri
  await closeZavodDb()
  await sql`ALTER TABLE position DROP COLUMN IF EXISTS wikidata_checked`.execute(db())
  await sql`ALTER TABLE position ADD COLUMN IF NOT EXISTS last_seen timestamp`.execute(db())
  await sql`ALTER TABLE statement DROP COLUMN IF EXISTS confidence`.execute(db())
  await sql`ALTER TABLE statement ADD COLUMN IF NOT EXISTS lang varchar(255)`.execute(db())
  await sql`ALTER TABLE IF EXISTS resolver_moved RENAME TO resolver`.execute(db())
})

type Case = { id: string; tables: ZavodTable[]; change?: string; uri?: string; says: RegExp }

test.for<Case>([
  { id: 'a column kontrol copies is gone', tables: ['position'], change: 'ALTER TABLE position DROP COLUMN last_seen', says: /position.*missing last_seen/ },
  { id: 'a column kontrol would not copy has come', tables: ['position'], change: 'ALTER TABLE position ADD COLUMN wikidata_checked boolean', says: /position.*unknown wikidata_checked/ },
  { id: 'a column kontrol reads is gone', tables: ['resolver', 'statement'], change: 'ALTER TABLE statement DROP COLUMN lang', says: /statement.*missing lang/ },
  { id: 'a table is not there', tables: ['resolver', 'statement'], change: 'ALTER TABLE resolver RENAME TO resolver_moved', says: /resolver does not exist/ },
  { id: 'no database is set', tables: ['position'], uri: '', says: /ZAVOD_DATABASE_URI/ },
  { id: 'the database cannot be reached', tables: ['position'], uri: 'postgresql://localhost:1/nowhere', says: /cannot be reached/ },
])("zavod's database is unavailable unless the tables asked for are as kontrol expects: $id", async ({ tables, change, uri, says }) => {
  await closeZavodDb()
  if (change) await sql.raw(change).execute(db())
  if (uri !== undefined) process.env.ZAVOD_DATABASE_URI = uri

  const opened = getZavodDb(...(tables as [ZavodTable]))

  await expect(opened).rejects.toMatchObject({ status: 503 })
  await expect(opened).rejects.toThrow(says)
})

test.for<{ id: string; tables: ZavodTable[]; change?: string }>([
  { id: 'nothing has changed', tables: ['position', 'review', 'review_entity', 'resolver', 'statement'] },
  { id: "another area's table has changed", tables: ['review', 'review_entity'], change: 'ALTER TABLE position DROP COLUMN last_seen' },
  { id: "another area's table is not there", tables: ['position'], change: 'ALTER TABLE resolver RENAME TO resolver_moved' },
  { id: 'a table kontrol only reads has a new column', tables: ['statement'], change: 'ALTER TABLE statement ADD COLUMN confidence real' },
])("zavod's database opens when the tables asked for are as kontrol expects: $id", async ({ tables, change }) => {
  await closeZavodDb()
  if (change) await sql.raw(change).execute(db())

  await expect(getZavodDb(...(tables as [ZavodTable]))).resolves.toBeDefined()
})
