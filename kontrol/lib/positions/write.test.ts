import { sql } from 'kysely'
import { expect, test } from 'vitest'
import { getZavodDb } from '../core/zavod.ts'
import { db, makeAccount, makePosition } from '../../test/fixtures.ts'
import { getPosition } from './read.ts'
import { updatePosition } from './write.ts'

async function versions(entityId: string) {
  const { rows } = await sql<{ topics: string[]; is_pep: boolean | null; live: boolean; modified_by: string | null }>`
    SELECT topics, is_pep, deleted_at IS NULL AS live, modified_by FROM position WHERE entity_id = ${entityId} ORDER BY id
  `.execute(db())
  return rows
}

test('a change supersedes the live version with a new one by the editor, and keeps the old one', async () => {
  const ada = await makeAccount('ada@example.org', ['position-editor'])
  await makePosition('Q1', { is_pep: null, topics: ['gov.head'], created_at: '2026-01-01 12:00:00' })

  const saved = await updatePosition(await getZavodDb('position'), 'Q1', { is_pep: false, topics: ['gov.head', 'gov.national'] }, ada)

  expect(saved).toMatchObject({ is_pep: false, topics: ['gov.head', 'gov.national'], modified_by: ada.name })
  expect(saved.created_at.toISOString()).toBe('2026-01-01T12:00:00.000Z')
  expect(saved.last_seen?.toISOString()).toBe('2026-06-01T03:00:00.000Z')
  expect(Math.abs(Date.now() - saved.modified_at!.getTime())).toBeLessThan(60_000)
  expect(await versions('Q1')).toEqual([
    { topics: ['gov.head'], is_pep: null, live: false, modified_by: null },
    { topics: ['gov.head', 'gov.national'], is_pep: false, live: true, modified_by: ada.name },
  ])
})

test.for([
  { id: 'the list replaces the one before', before: ['gov.national', 'gov.head'], topics: ['gov.state', 'gov.soe'], after: ['gov.state', 'gov.soe'] },
  { id: 'an empty list leaves none', before: ['gov.national', 'gov.head'], topics: [], after: [] },
  { id: 'a topic named twice is held once', before: [], topics: ['gov.head', 'gov.head'], after: ['gov.head'] },
  { id: "the crawler's topics stay when left out", before: ['role.pep', 'gov.head'], topics: ['gov.igo'], after: ['role.pep', 'gov.igo'] },
  { id: "the crawler's topics may be sent back", before: ['role.pep', 'gov.head'], topics: ['role.pep', 'gov.igo'], after: ['role.pep', 'gov.igo'] },
  { id: 'two scopes it already has may be sent back', before: ['gov.national', 'gov.igo'], topics: ['gov.national', 'gov.igo', 'gov.head'], after: ['gov.national', 'gov.igo', 'gov.head'] },
] as const)('the topics named are the topics it has from then on: $id', async ({ before, topics, after }) => {
  const ada = await makeAccount('ada@example.org')
  await makePosition('Q1', { topics: [...before] })

  const saved = await updatePosition(await getZavodDb('position'), 'Q1', { topics: [...topics] }, ada)

  expect(saved.topics).toEqual(after)
})

test.for([
  { id: 'two scopes', before: ['gov.national'], topics: ['gov.national', 'gov.igo'] },
  { id: 'a topic that cannot be set here', before: [], topics: ['role.pep'] },
] as const)('a list of topics a position may not have is refused: $id', async ({ before, topics }) => {
  const ada = await makeAccount('ada@example.org')
  await makePosition('Q1', { topics: [...before] })

  const change = updatePosition(await getZavodDb('position'), 'Q1', { topics: [...topics] }, ada)

  await expect(change).rejects.toMatchObject({ status: 400 })
  expect(await versions('Q1')).toHaveLength(1)
})

test('a change that changes nothing writes no version', async () => {
  const ada = await makeAccount('ada@example.org')
  await makePosition('Q1', { is_pep: true, topics: ['gov.head'] })

  const saved = await updatePosition(await getZavodDb('position'), 'Q1', { is_pep: true, topics: ['gov.head'] }, ada)

  expect(saved).toEqual(await getPosition(await getZavodDb('position'), 'Q1'))
  expect(await versions('Q1')).toHaveLength(1)
})

test('changes made at once leave one live version', async () => {
  const ada = await makeAccount('ada@example.org')
  const bob = await makeAccount('bob@example.org')
  await makePosition('Q1', { is_pep: null })
  const zavod = await getZavodDb('position')

  await Promise.all([
    updatePosition(zavod, 'Q1', { topics: ['gov.head'] }, ada),
    updatePosition(zavod, 'Q1', { topics: ['gov.soe'] }, bob),
    updatePosition(zavod, 'Q1', { is_pep: true }, ada),
  ])

  const position = await getPosition(zavod, 'Q1')
  expect(position.is_pep).toBe(true)
  expect(position.topics).toHaveLength(1)
  expect((await versions('Q1')).filter((version) => version.live)).toHaveLength(1)
})

test('a position nobody has enrolled cannot be changed', async () => {
  const ada = await makeAccount('ada@example.org')
  await makePosition('Q1', { superseded: true })

  await expect(updatePosition(await getZavodDb('position'), 'Q1', { is_pep: true }, ada)).rejects.toMatchObject({ status: 404 })
})
