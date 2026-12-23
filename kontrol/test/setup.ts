import { sql } from 'kysely'
import { afterAll, afterEach, beforeEach, inject, vi } from 'vitest'

// Settings are read when `lib/settings.ts` is first imported, which is after this file runs.
process.env.KONTROL_DATABASE_URL = inject('databaseUrl')
process.env.ZAVOD_DATABASE_URI = inject('databaseUrl')
delete process.env.HUBSPOT_API_KEY
delete process.env.HUBSPOT_PORTAL_ID
delete process.env.GITHUB_TOKEN

const { getDb } = await import('../lib/core/db.ts')
const { closeZavodDb } = await import('../lib/core/zavod.ts')

beforeEach(async () => {
  await sql`TRUNCATE account, dataset, plan_source, plan_dataset_link, plan_issue, plan_signal, plan_company, plan_territory, plan_alias, plan_event, position, review, review_entity, resolver, statement RESTART IDENTITY CASCADE`.execute(
    getDb(),
  )
})

afterEach(() => {
  vi.unstubAllGlobals()
})

afterAll(async () => {
  await closeZavodDb()
  await getDb().destroy()
})
