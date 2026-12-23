import { sql } from 'kysely'
import { expect, test } from 'vitest'
import { getZavodDb } from '../core/zavod.ts'
import { db, makeAccount, makeReview } from '../../test/fixtures.ts'
import { getReview } from './read.ts'
import type { ReviewChanges } from './schemas.ts'
import { updateReview } from './write.ts'

async function versions(key: string) {
  const { rows } = await sql<{ extracted_data: unknown; accepted: boolean; live: boolean; modified_by: string }>`
    SELECT extracted_data, accepted, deleted_at IS NULL AS live, modified_by FROM review WHERE key = ${key} ORDER BY id
  `.execute(db())
  return rows
}

async function save(key: string, changes: ReviewChanges, email = 'ada@example.org') {
  const account = await makeAccount(email, ['review-editor'])
  return updateReview(await getZavodDb('review', 'review_entity'), 'xx_notices', key, changes, account)
}

test('a save supersedes the review with a new version by the editor, and keeps the old one and what the crawler wrote', async () => {
  await makeReview('a', { original_extraction: { names: ['first'] }, source_url: 'https://example.org/a', entities: ['xx-1'] })
  const before = await getReview(await getZavodDb('review', 'review_entity'), 'xx_notices', 'a')

  const saved = await save('a', { extracted_data: { names: ['Ada'] }, accepted: true })

  expect(saved).toEqual({ ...before, extracted_data: { names: ['Ada'] }, accepted: true, modified_by: 'ada@example.org', modified_at: saved.modified_at })
  expect(Math.abs(Date.now() - saved.modified_at.getTime())).toBeLessThan(60_000)
  expect(await versions('a')).toEqual([
    { extracted_data: { names: ['a'] }, accepted: false, live: false, modified_by: 'zavod' },
    { extracted_data: { names: ['Ada'] }, accepted: true, live: true, modified_by: 'ada@example.org' },
  ])
})

test.for([
  { id: 'accepting keeps the extraction', was: false, changes: { accepted: true }, accepted: true, names: ['a'] },
  { id: 'taking acceptance back keeps the extraction', was: true, changes: { accepted: false }, accepted: false, names: ['a'] },
  { id: 'correcting keeps it to do', was: false, changes: { extracted_data: { names: ['Ada'] } }, accepted: false, names: ['Ada'] },
  { id: 'correcting keeps it accepted', was: true, changes: { extracted_data: { names: ['Ada'] } }, accepted: true, names: ['Ada'] },
])('a save changes only what it names: $id', async ({ was, changes, accepted, names }) => {
  await makeReview('a', { accepted: was })

  const saved = await save('a', changes)

  expect(saved).toMatchObject({ accepted, extracted_data: { names } })
})

test.for([
  { id: 'nothing named', changes: {} },
  { id: 'the acceptance it has', changes: { accepted: true } },
  { id: 'the extraction it has, fields in another order', changes: { extracted_data: { owner: null, names: ['a'] } } },
])('a save that changes nothing writes no version: $id', async ({ changes }) => {
  await makeReview('a', { accepted: true, extracted_data: { names: ['a'], owner: null } })

  const saved = await save('a', changes)

  expect(saved).toMatchObject({ modified_by: 'zavod' })
  expect(await versions('a')).toHaveLength(1)
})

test.for([
  { id: 'a required field missing', data: { owner: null } },
  { id: 'one value where a list belongs', data: { names: 'Ada' } },
  { id: 'a field the schema does not name', data: { names: ['Ada'], name: 'Ada' } },
])('a correction that does not match the schema is refused and nothing is written: $id', async ({ data }) => {
  await makeReview('a')

  const change = save('a', { extracted_data: data, accepted: true })

  await expect(change).rejects.toMatchObject({ status: 400, message: expect.stringContaining('does not match the schema') })
  expect(await versions('a')).toEqual([{ extracted_data: { names: ['a'] }, accepted: false, live: true, modified_by: 'zavod' }])
})

test('saves made at once leave one review standing, with all of them kept as versions', async () => {
  await makeReview('a')

  await Promise.all([
    save('a', { extracted_data: { names: ['Ada'] } }, 'ada@example.org'),
    save('a', { extracted_data: { names: ['Bob'] } }, 'bob@example.org'),
    save('a', { accepted: true }, 'cy@example.org'),
  ])

  const all = await versions('a')
  expect(all).toHaveLength(4)
  expect(all.filter((version) => version.live)).toHaveLength(1)
  expect(await getReview(await getZavodDb('review', 'review_entity'), 'xx_notices', 'a')).toMatchObject({ accepted: true })
})

test('a review the latest run no longer asks for can still be saved', async () => {
  await makeReview('gone', { version: '20260501030000-abc' })
  await makeReview('latest')

  const saved = await save('gone', { accepted: true })

  expect(saved).toMatchObject({ accepted: true, current: false, last_seen_version: '20260501030000-abc' })
})

test('a review that does not stand cannot be saved', async () => {
  await makeReview('old', { superseded: true })

  await expect(save('old', { accepted: true })).rejects.toMatchObject({ status: 404 })
})
