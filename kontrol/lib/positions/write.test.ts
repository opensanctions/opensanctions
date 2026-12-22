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
  const ada = await makeAccount('ada@example.org', ['positions-editor'])
  await makePosition('Q1', { is_pep: null, topics: ['gov.head'], created_at: '2026-01-01 12:00:00' })

  const saved = await updatePosition(await getZavodDb(), 'Q1', { is_pep: false, add: ['gov.national'] }, ada)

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
  { id: 'no scope before', before: ['gov.head'], add: ['gov.state'], after: ['gov.head', 'gov.state'] },
  { id: 'one scope before', before: ['gov.national', 'gov.head'], add: ['gov.state'], after: ['gov.head', 'gov.state'] },
  { id: 'two scopes before', before: ['gov.national', 'gov.igo'], add: ['gov.muni'], after: ['gov.muni'] },
  { id: 'two scopes stay when a role changes', before: ['gov.national', 'gov.igo'], add: ['gov.head'], after: ['gov.national', 'gov.igo', 'gov.head'] },
] as const)('setting a scope replaces any other scope: $id', async ({ before, add, after }) => {
  const ada = await makeAccount('ada@example.org')
  await makePosition('Q1', { topics: [...before] })

  const saved = await updatePosition(await getZavodDb(), 'Q1', { add: [...add] }, ada)

  expect(saved.topics).toEqual(after)
})

test('naming two scopes at once is refused', async () => {
  const ada = await makeAccount('ada@example.org')
  await makePosition('Q1')

  const change = updatePosition(await getZavodDb(), 'Q1', { add: ['gov.national', 'gov.igo'] }, ada)

  await expect(change).rejects.toMatchObject({ status: 400 })
  expect(await versions('Q1')).toHaveLength(1)
})

test('topics the screen does not set survive a change', async () => {
  const ada = await makeAccount('ada@example.org')
  await makePosition('Q1', { topics: ['role.pep', 'gov.national', 'gov.head'] })

  const saved = await updatePosition(await getZavodDb(), 'Q1', { add: ['gov.igo'], remove: ['gov.head'] }, ada)

  expect(saved.topics).toEqual(['role.pep', 'gov.igo'])
})

test('a change that changes nothing writes no version', async () => {
  const ada = await makeAccount('ada@example.org')
  await makePosition('Q1', { is_pep: true, topics: ['gov.head'] })

  const saved = await updatePosition(await getZavodDb(), 'Q1', { is_pep: true, add: ['gov.head'], remove: ['gov.soe'] }, ada)

  expect(saved).toEqual(await getPosition(await getZavodDb(), 'Q1'))
  expect(await versions('Q1')).toHaveLength(1)
})

test('changes made at once to different topics all hold', async () => {
  const ada = await makeAccount('ada@example.org')
  const bob = await makeAccount('bob@example.org')
  await makePosition('Q1', { is_pep: null })
  const zavod = await getZavodDb()

  await Promise.all([
    updatePosition(zavod, 'Q1', { add: ['gov.head'] }, ada),
    updatePosition(zavod, 'Q1', { add: ['gov.soe'] }, bob),
    updatePosition(zavod, 'Q1', { is_pep: true }, ada),
  ])

  const position = await getPosition(zavod, 'Q1')
  expect(position.is_pep).toBe(true)
  expect([...position.topics].sort()).toEqual(['gov.head', 'gov.soe'])
  expect((await versions('Q1')).filter((version) => version.live)).toHaveLength(1)
})

test('a position nobody has enrolled cannot be changed', async () => {
  const ada = await makeAccount('ada@example.org')
  await makePosition('Q1', { superseded: true })

  await expect(updatePosition(await getZavodDb(), 'Q1', { is_pep: true }, ada)).rejects.toMatchObject({ status: 404 })
})
