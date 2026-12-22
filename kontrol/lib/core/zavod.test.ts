import { sql } from 'kysely'
import { afterEach, expect, test } from 'vitest'
import { db } from '../../test/fixtures.ts'
import { closeZavodDb, getZavodDb } from './zavod.ts'

const uri = process.env.ZAVOD_DATABASE_URI

afterEach(async () => {
  process.env.ZAVOD_DATABASE_URI = uri
  await closeZavodDb()
  await sql`ALTER TABLE position DROP COLUMN IF EXISTS wikidata_checked`.execute(db())
  await sql`ALTER TABLE position ADD COLUMN IF NOT EXISTS last_seen timestamp`.execute(db())
})

test.for([
  { id: 'a column kontrol copies is gone', change: 'ALTER TABLE position DROP COLUMN last_seen', says: /position.*missing last_seen/ },
  { id: 'a column kontrol would not copy has come', change: 'ALTER TABLE position ADD COLUMN wikidata_checked boolean', says: /position.*unknown wikidata_checked/ },
  { id: 'no database is set', uri: '', says: /ZAVOD_DATABASE_URI/ },
  { id: 'the database cannot be reached', uri: 'postgresql://localhost:1/nowhere', says: /cannot be reached/ },
])("zavod's database is unavailable unless it is as kontrol expects: $id", async ({ change, uri, says }) => {
  await closeZavodDb()
  if (change) await sql.raw(change).execute(db())
  if (uri !== undefined) process.env.ZAVOD_DATABASE_URI = uri

  const opened = getZavodDb()

  await expect(opened).rejects.toMatchObject({ status: 503 })
  await expect(opened).rejects.toThrow(says)
})

test("zavod's database opens when its tables are as expected", async () => {
  await expect(getZavodDb()).resolves.toBeDefined()
})
