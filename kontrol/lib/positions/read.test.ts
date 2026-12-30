import { sql } from 'kysely'
import { expect, test } from 'vitest'
import { getZavodDb } from '../core/zavod.ts'
import { db, makePosition } from '../../test/fixtures.ts'
import { listPositions, countPositionFacets } from './read.ts'
import { PositionListQuery } from './schemas.ts'

async function list(query: Record<string, string | undefined> = {}) {
  return listPositions(await getZavodDb('position'), PositionListQuery.parse(query))
}

test('the list holds each position as it is now, newest first', async () => {
  await makePosition('Q1', { created_at: '2026-01-01 00:00:00', topics: ['gov.head'], superseded: true })
  await makePosition('Q1', { created_at: '2026-01-01 00:00:00', topics: ['gov.soe'], subnational_areas: null })
  await makePosition('Q2', { created_at: '2026-03-01 00:00:00' })
  await makePosition('Q3', { created_at: '2026-02-01 00:00:00' })

  const page = await list()

  expect(page.total).toBe(3)
  expect(page.positions.map((position) => position.entity_id)).toEqual(['Q2', 'Q3', 'Q1'])
  expect(page.positions[2]).toMatchObject({ topics: ['gov.soe'], subnational_areas: [] })
})

test.for([
  { id: 'part of the caption, in any case', query: { q: 'MINISTER' }, found: ['Q1', 'pos-2'] },
  { id: 'an exact entity id', query: { q: 'pos-2' }, found: ['pos-2'] },
  { id: 'part of an entity id finds nothing', query: { q: 'pos-' }, found: [] },
  { id: 'dataset', query: { dataset: 'wd_peps' }, found: ['Q1'] },
  { id: 'country, as a whole code', query: { country: 'de' }, found: ['Q1'] },
  { id: 'country, in any case', query: { country: 'DE' }, found: ['Q1'] },
  { id: 'a code inside a longer one does not count', query: { country: 'd' }, found: [] },
  { id: 'decided to be a PEP', query: { is_pep: 'true' }, found: ['Q1'] },
  { id: 'decided not to be', query: { is_pep: 'false' }, found: ['pos-2'] },
  { id: 'undecided', query: { is_pep: 'null' }, found: ['pos-3'] },
  { id: 'a topic it has', query: { topic: 'gov.head' }, found: ['Q1'] },
  { id: 'a topic from its crawler', query: { topic: 'role.pep' }, found: ['pos-2'] },
  { id: 'no topic at all', query: { topic: 'none' }, found: ['pos-3'] },
  { id: 'filters together', query: { q: 'minister', is_pep: 'false' }, found: ['pos-2'] },
])('a filter narrows the list: $id', async ({ query, found }) => {
  await makePosition('Q1', { caption: 'Minister of Finance', countries: ['de', 'eu'], dataset: 'wd_peps', is_pep: true, topics: ['gov.national', 'gov.head'] })
  await makePosition('pos-2', { caption: 'Deputy minister', countries: ['dk'], is_pep: false, topics: ['role.pep'] })
  await makePosition('pos-3', { caption: 'Mayor', countries: ['dk-fo'], is_pep: null })

  const page = await list(query)

  expect(page.positions.map((position) => position.entity_id).sort()).toEqual([...found].sort())
  expect(page.total).toBe(found.length)
})

test.for([
  { id: 'the whole list takes its total from them', query: {}, total: 7 },
  { id: 'a narrowed list counts its own matches', query: { dataset: 'dk_pep' }, total: 1 },
])('a list given facets: $id', async ({ query, total }) => {
  await makePosition('pos-1')
  const facets = { datasets: [], countries: [], topics: [], is_pep: { true: 4, false: 2, null: 1 } }

  const page = await listPositions(await getZavodDb('position'), PositionListQuery.parse(query), facets)

  expect(page.total).toBe(total)
})

test.for([
  { limit: '1000', accepted: true },
  { limit: '1001', accepted: false },
  { limit: '0', accepted: false },
])('a page holds up to a thousand positions: limit $limit', async ({ limit, accepted }) => {
  expect(PositionListQuery.safeParse({ limit }).success).toBe(accepted)
})

test('a page starts at its offset and still counts every match', async () => {
  await sql`
    INSERT INTO position (entity_id, caption, countries, topics, dataset, created_at)
    SELECT 'p' || n, 'Position', '["dk"]', '[]', 'dk_pep', timestamp '2026-01-01' + n * interval '1 minute'
      FROM generate_series(1, 120) AS n`.execute(db())

  const page = await list({ limit: '100', offset: '100' })

  expect(page.total).toBe(120)
  expect(page.positions.map((position) => position.entity_id)).toEqual(
    Array.from({ length: 20 }, (_, i) => `p${20 - i}`),
  )
})

test.for([
  { id: 'newest first', sort: '-created', order: ['new', 'tie-a', 'tie-b', 'old'] },
  { id: 'oldest first', sort: 'created', order: ['old', 'tie-a', 'tie-b', 'new'] },
  { id: 'last changed first, the unchanged last', sort: '-modified', order: ['old', 'tie-b', 'new', 'tie-a'] },
  { id: 'longest unchanged first, the unchanged last', sort: 'modified', order: ['tie-b', 'old', 'new', 'tie-a'] },
])('the list can be ordered: $id', async ({ sort, order }) => {
  // positions tied in the order follow by entity id
  await makePosition('tie-b', { created_at: '2026-02-01 00:00:00', modified_at: '2026-05-01 00:00:00' })
  await makePosition('old', { created_at: '2026-01-01 00:00:00', modified_at: '2026-06-01 00:00:00' })
  await makePosition('tie-a', { created_at: '2026-02-01 00:00:00' })
  await makePosition('new', { created_at: '2026-03-01 00:00:00' })

  expect((await list({ sort })).positions.map((position) => position.entity_id)).toEqual(order)
})

test('a random draw holds matching positions in an order of its own', async () => {
  await sql`
    INSERT INTO position (entity_id, caption, countries, topics, dataset, created_at)
    SELECT 'p' || n, 'Position', '["dk"]', '[]', 'dk_pep', timestamp '2026-01-01' + n * interval '1 minute'
      FROM generate_series(1, 40) AS n`.execute(db())
  await makePosition('other', { dataset: 'se_pep' })
  const ids = async (query: Record<string, string>) =>
    (await list({ dataset: 'dk_pep', ...query })).positions.map((position) => position.entity_id)

  const drawn = await ids({ sort: 'random' })

  expect(drawn).not.toEqual(await ids({}))
  expect([...drawn].sort()).toEqual((await ids({})).sort())
  expect(await ids({ sort: 'random', limit: '5' })).toHaveLength(5)
})

test('the facets count positions as they are now', async () => {
  await makePosition('Q1', { countries: ['de', 'eu'], dataset: 'wd_peps', is_pep: true, topics: ['gov.national', 'gov.head'] })
  await makePosition('Q1', { countries: ['fr'], dataset: 'wd_peps', is_pep: null, superseded: true })
  await makePosition('pos-2', { countries: ['de'], is_pep: null })

  expect(await countPositionFacets(await getZavodDb('position'))).toEqual({
    datasets: [
      { value: 'dk_pep', count: 1 },
      { value: 'wd_peps', count: 1 },
    ],
    countries: [
      { value: 'de', count: 2 },
      { value: 'eu', count: 1 },
    ],
    topics: [
      { value: 'none', count: 1 },
      { value: 'gov.head', count: 1 },
      { value: 'gov.national', count: 1 },
    ],
    is_pep: { true: 1, false: 0, null: 1 },
  })
})
