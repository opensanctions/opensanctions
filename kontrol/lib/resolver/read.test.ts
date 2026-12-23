import { expect, test } from 'vitest'
import { getZavodDb } from '../core/zavod.ts'
import { makeDecision, makeStatement } from '../../test/fixtures.ts'
import { listEntityStatements, getEntity, listDecisions } from './read.ts'
import { DecisionListQuery, StatementQuery } from './schemas.ts'

const zavod = () => getZavodDb('resolver', 'statement')
const NK = 'NK-7mzQbsSNixbSdMGZxAbPjh'

async function entity(id: string) {
  return getEntity(await zavod(), id)
}

async function decisions(query: Record<string, string | undefined> = {}) {
  return listDecisions(await zavod(), DecisionListQuery.parse(query))
}

async function statements(id: string, query: Record<string, string | undefined> = {}) {
  return listEntityStatements(await zavod(), id, StatementQuery.parse(query))
}

/**
 * One entity led by a QID: two records behind a generated ID, a chain of two, a pair that closes a loop and a
 * record that has no statements. Around it, records decided to be different or left unsure, and what was undone.
 */
async function putin() {
  await makeDecision(NK, 'ofac-1', 'positive', { created_at: '2022-02-26T17:40:51' })
  await makeDecision(NK, 'gb-hmt-1', 'positive', { created_at: '2022-02-26T17:40:52' })
  await makeDecision(NK, 'old-1', 'positive', { created_at: '2022-02-27T09:00:00' })
  await makeDecision('Q7747', NK, 'positive', { created_at: '2024-03-11T09:14:02' })
  await makeDecision('Q7747', 'eu-1', 'positive', { created_at: '2025-06-02T03:11:45', user: 'zavod/xref-auto' })
  await makeDecision('eu-1', 'ch-1', 'positive', { created_at: '2025-06-04T10:02:19', user: 'ben@example.org' })
  await makeDecision('ofac-1', 'eu-1', 'positive', { created_at: '2025-07-01T08:00:00' })

  await makeDecision('Q7747', 'ru-1', 'negative', { created_at: '2023-08-21T08:30:12', user: 'ben@example.org' })
  await makeDecision('ofac-1', 'xx-9', 'negative', { created_at: '2022-03-02T11:05:40' })
  await makeDecision('Q999', 'xx-9', 'positive', { created_at: '2021-01-01T00:00:00' })
  await makeDecision('gb-hmt-1', 'zz-1', 'unsure', { created_at: '2024-01-17T14:48:27', user: 'ben@example.org' })
  await makeDecision('Q7747', 'ch-1', 'unsure', { created_at: '2025-05-30T12:20:08', deleted_at: '2025-06-04T10:02:19' })
  await makeDecision(NK, 'ru-1', 'positive', { created_at: '2023-08-19T03:12:40', deleted_at: '2023-08-21T08:29:55' })
  await makeDecision('Q7747', 'kg-1', 'no_judgement', { created_at: '2026-01-05T00:00:00', score: 0.87 })

  const wikidata = { dataset: 'wikidata', canonical_id: 'Q7747' }
  await makeStatement('Q7747', 'id', 'Q7747', { ...wikidata, first_seen: '2021-10-04 00:00:00', last_seen: '2026-12-22 00:00:00' })
  await makeStatement('Q7747', 'name', 'Vladimir Putin', { ...wikidata, lang: 'eng' })
  await makeStatement('Q7747', 'birthDate', '1952-10-07', { ...wikidata, prop_type: 'date' })
  await makeStatement('Q7747', 'id', 'Q7747', { dataset: 'wd_peps', canonical_id: 'Q7747', first_seen: '2022-01-01 00:00:00', last_seen: '2026-12-20 00:00:00' })
  await makeStatement('Q7747', 'topics', 'role.pep', { dataset: 'wd_peps', canonical_id: 'Q7747', prop_type: 'topic' })
  const ofac = { dataset: 'us_ofac_sdn', canonical_id: 'Q7747' }
  await makeStatement('ofac-1', 'id', 'ofac-1', ofac)
  await makeStatement('ofac-1', 'name', 'Vladimir Vladimirovich PUTIN', { ...ofac, original_value: 'PUTIN, Vladimir Vladimirovich' })
  await makeStatement('ofac-1', 'birthDate', '1952-10-07', { ...ofac, prop_type: 'date', original_value: '07 Oct 1952' })
  await makeStatement('gb-hmt-1', 'id', 'gb-hmt-1', { dataset: 'gb_hmt_sanctions', canonical_id: NK })
  await makeStatement('gb-hmt-1', 'name', 'Vladimir PUTIN', { dataset: 'gb_hmt_sanctions', canonical_id: NK })
  await makeStatement('eu-1', 'id', 'eu-1', { dataset: 'eu_fsf', canonical_id: 'Q7747' })
  await makeStatement('eu-1', 'name', 'Vladimir PUTIN', { dataset: 'eu_fsf', canonical_id: 'Q7747' })
  await makeStatement('ch-1', 'id', 'ch-1', { dataset: 'ch_seco_sanctions', canonical_id: 'Q7747', schema: 'LegalEntity' })
  await makeStatement('ch-1', 'birthDate', '1952', { dataset: 'ch_seco_sanctions', canonical_id: 'Q7747', schema: 'LegalEntity' })
  await makeStatement('ru-1', 'id', 'ru-1', { dataset: 'ru_egrul' })
  await makeStatement('ru-1', 'name', 'Namesake', { dataset: 'ru_egrul' })
}

const MEMBERS = ['Q7747', NK, 'old-1', 'ofac-1', 'gb-hmt-1', 'eu-1', 'ch-1']

test.for([
  { id: 'its canonical ID', asked: 'Q7747' },
  { id: 'a generated ID inside it', asked: NK },
  { id: 'a record joined to the canonical ID', asked: 'eu-1' },
  { id: 'a record reached through another record', asked: 'ch-1' },
  { id: 'a record without statements', asked: 'old-1' },
])("any member's ID leads to the same entity, named by its largest ID: $id", async ({ asked }) => {
  await putin()

  const found = await entity(asked)

  expect(found.id).toBe(asked)
  expect(found.canonical_id).toBe('Q7747')
  expect(found.members.map((member) => member.id)).toEqual(MEMBERS)
})

test.for([
  { id: 'a live positive decision joins', judgement: 'positive', fields: {}, joined: true },
  { id: 'a deleted one does not', judgement: 'positive', fields: { deleted_at: '2026-02-01T00:00:00' }, joined: false },
  { id: 'a negative one does not', judgement: 'negative', fields: {}, joined: false },
  { id: 'an unsure one does not', judgement: 'unsure', fields: {}, joined: false },
  { id: 'a suggestion does not', judgement: 'no_judgement', fields: { score: 0.9 }, joined: false },
] as const)('only live positive decisions join IDs: $id', async ({ judgement, fields, joined }) => {
  await makeStatement('a-1', 'name', 'A')
  await makeDecision('a-1', 'b-1', judgement, fields)

  const found = await entity('a-1')

  expect(found.members.map((member) => member.id)).toEqual(joined ? ['b-1', 'a-1'] : ['a-1'])
  expect(found.canonical_id).toBe(joined ? 'b-1' : 'a-1')
})

test.for([
  { id: 'a record with statements and no decision', asked: 'ru-2', known: true },
  { id: 'an ID only a deleted decision mentions', asked: 'gone-1', known: true },
  { id: 'an ID only a negative decision mentions', asked: 'apart-1', known: true },
  { id: 'an ID only a suggestion mentions', asked: 'maybe-1', known: false },
  { id: 'an ID nothing mentions', asked: 'ofac-', known: false },
])('an ID is known by a decision or a statement: $id', async ({ asked, known }) => {
  await makeStatement('ru-2', 'name', 'Namesake')
  await makeDecision('gone-1', 'x-1', 'positive', { deleted_at: '2026-02-01T00:00:00' })
  await makeDecision('apart-1', 'x-2', 'negative')
  await makeDecision('maybe-1', 'x-3', 'no_judgement', { score: 0.5 })

  if (known) {
    expect(await entity(asked)).toMatchObject({ canonical_id: asked, members: [{ id: asked }] })
    expect(await statements(asked)).toHaveLength(asked === 'ru-2' ? 1 : 0)
  } else {
    await expect(entity(asked)).rejects.toMatchObject({ status: 404, message: `Nothing known about ${asked}` })
    await expect(statements(asked)).rejects.toMatchObject({ status: 404 })
  }
})

test('a member is summed up from its statements, and says what it was loaded as', async () => {
  await putin()

  const members = Object.fromEntries((await entity('Q7747')).members.map((member) => [member.id, member]))

  expect(members['Q7747']).toEqual({
    id: 'Q7747',
    statements: 3,
    schemata: ['Person'],
    datasets: ['wd_peps', 'wikidata'],
    first_seen: new Date('2021-10-04T00:00:00Z'),
    last_seen: new Date('2026-12-22T00:00:00Z'),
    loaded_as: ['Q7747'],
  })
  expect(members['ofac-1']).toMatchObject({ statements: 2, datasets: ['us_ofac_sdn'], loaded_as: ['Q7747'] })
  expect(members['gb-hmt-1']).toMatchObject({ statements: 1, loaded_as: [NK] })
  expect(members['ch-1']).toMatchObject({ statements: 1, schemata: ['LegalEntity'] })
  const none = { statements: 0, schemata: [], datasets: [], first_seen: null, last_seen: null, loaded_as: [] }
  expect(members[NK]).toEqual({ id: NK, ...none })
  expect(members['old-1']).toEqual({ id: 'old-1', ...none })
})

test("an entity's decisions are all that touch a member, newest first, each naming the outside ID and its entity", async () => {
  await putin()

  const found = (await entity('ofac-1')).decisions

  expect(found.map((d) => [d.judgement, d.target, d.source, d.deleted_at, d.other_id, d.other_canonical_id])).toEqual([
    ['positive', 'ofac-1', 'eu-1', null, null, null],
    ['positive', 'eu-1', 'ch-1', null, null, null],
    ['positive', 'Q7747', 'eu-1', null, null, null],
    ['unsure', 'Q7747', 'ch-1', '2025-06-04T10:02:19', null, null],
    ['positive', 'Q7747', NK, null, null, null],
    ['unsure', 'zz-1', 'gb-hmt-1', null, 'zz-1', 'zz-1'],
    ['negative', 'Q7747', 'ru-1', null, 'ru-1', 'ru-1'],
    ['positive', NK, 'ru-1', '2023-08-21T08:29:55', 'ru-1', 'ru-1'],
    ['negative', 'xx-9', 'ofac-1', null, 'xx-9', 'Q999'],
    ['positive', NK, 'old-1', null, null, null],
    ['positive', NK, 'gb-hmt-1', null, null, null],
    ['positive', NK, 'ofac-1', null, null, null],
  ])
  expect(found[2]).toMatchObject({ user: 'zavod/xref-auto', created_at: '2025-06-02T03:11:45' })
  expect(found[0]).not.toHaveProperty('score')
})

test.for([
  { id: 'all of them, record by record in the order of the members', query: {}, found: ['Q7747 birthDate', 'Q7747 name', 'Q7747 topics', 'ofac-1 birthDate', 'ofac-1 name', 'gb-hmt-1 name', 'eu-1 name', 'ch-1 birthDate'] },
  { id: 'one dataset', query: { dataset: 'wikidata' }, found: ['Q7747 birthDate', 'Q7747 name'] },
  { id: 'one property', query: { prop: 'birthDate' }, found: ['Q7747 birthDate', 'ofac-1 birthDate', 'ch-1 birthDate'] },
  { id: 'both', query: { dataset: 'us_ofac_sdn', prop: 'name' }, found: ['ofac-1 name'] },
  { id: 'a dataset no member is in', query: { dataset: 'ru_egrul' }, found: [] },
])("an entity's statements are its members', narrowed by dataset and property: $id", async ({ query, found }) => {
  await putin()

  const rows = await statements('gb-hmt-1', query)

  expect(rows.map((row) => `${row.entity_id} ${row.prop}`)).toEqual(found)
})

test('a statement is returned as it is stored', async () => {
  await putin()

  const [row] = await statements('Q7747', { dataset: 'us_ofac_sdn', prop: 'birthDate' })

  expect(row).toEqual({
    id: 'us_ofac_sdn:ofac-1:birthDate:1952-10-07',
    entity_id: 'ofac-1',
    canonical_id: 'Q7747',
    prop: 'birthDate',
    prop_type: 'date',
    schema: 'Person',
    value: '1952-10-07',
    original_value: '07 Oct 1952',
    dataset: 'us_ofac_sdn',
    origin: null,
    lang: null,
    external: false,
    first_seen: new Date('2026-01-01T00:00:00Z'),
    last_seen: new Date('2026-06-01T00:00:00Z'),
  })
})

test('the decisions list holds live decisions, newest first, by default', async () => {
  await putin()

  const rows = await decisions()

  expect(rows).toHaveLength(11)
  expect(rows.every((row) => row.deleted_at === null && row.judgement !== 'no_judgement')).toBe(true)
  expect(rows.slice(0, 3).map((row) => row.created_at)).toEqual(['2025-07-01T08:00:00', '2025-06-04T10:02:19', '2025-06-02T03:11:45'])
  expect(rows[2]).toEqual({
    id: expect.any(Number),
    target: 'Q7747',
    source: 'eu-1',
    judgement: 'positive',
    score: null,
    user: 'zavod/xref-auto',
    created_at: '2025-06-02T03:11:45',
    deleted_at: null,
  })
})

test.for([
  { id: 'either side of the pair', query: { id: 'ofac-1' }, found: ['ofac-1/eu-1', 'xx-9/ofac-1', `${NK}/ofac-1`] },
  { id: 'the target', query: { target: 'eu-1' }, found: ['eu-1/ch-1'] },
  { id: 'the source', query: { source: 'eu-1' }, found: ['ofac-1/eu-1', 'Q7747/eu-1'] },
  { id: 'a judgement', query: { judgement: 'negative' }, found: ['Q7747/ru-1', 'xx-9/ofac-1'] },
  { id: 'a user', query: { user: 'zavod/xref-auto' }, found: ['Q7747/eu-1'] },
  { id: 'deleted rows', query: { state: 'deleted' }, found: ['Q7747/ch-1', `${NK}/ru-1`] },
  { id: 'live and deleted rows', query: { state: 'all', id: 'ru-1' }, found: ['Q7747/ru-1', `${NK}/ru-1`] },
  { id: 'suggestions, asked for by name', query: { judgement: 'no_judgement' }, found: ['Q7747/kg-1'] },
  { id: 'filters together', query: { id: 'Q7747', judgement: 'unsure', state: 'all' }, found: ['Q7747/ch-1'] },
  { id: 'an ID nothing mentions', query: { id: 'ofac-' }, found: [] },
])('a filter narrows the decisions: $id', async ({ query, found }) => {
  await putin()

  const rows = await decisions(query)

  expect(rows.map((row) => `${row.target}/${row.source}`)).toEqual(found)
})

test.for([
  { id: 'oldest first', query: { sort: 'created', limit: '2' }, found: ['2021-01-01T00:00:00', '2022-02-26T17:40:51'] },
  { id: 'newest first', query: { sort: '-created', limit: '2' }, found: ['2025-07-01T08:00:00', '2025-06-04T10:02:19'] },
  { id: 'first deleted first, live rows last', query: { sort: 'deleted', state: 'all', limit: '3' }, found: ['2023-08-19T03:12:40', '2025-05-30T12:20:08', '2021-01-01T00:00:00'] },
  { id: 'last deleted first, live rows last', query: { sort: '-deleted', state: 'all', limit: '3' }, found: ['2025-05-30T12:20:08', '2023-08-19T03:12:40', '2025-07-01T08:00:00'] },
  { id: 'a later page', query: { limit: '2', offset: '2' }, found: ['2025-06-02T03:11:45', '2024-03-11T09:14:02'] },
  { id: 'past the end', query: { offset: '11' }, found: [] },
])('a sort and a page order the decisions: $id', async ({ query, found }) => {
  await putin()

  const rows = await decisions(query)

  expect(rows.map((row) => row.created_at)).toEqual(found)
})

test.for([
  { id: 'the most a page may hold', limit: '10000', says: null },
  { id: 'more than that', limit: '10001', says: /limit must be at most 10000/ },
  { id: 'none', limit: '0', says: /limit must be a positive integer/ },
])('a page of decisions holds up to ten thousand: $id', ({ limit, says }) => {
  const parsed = DecisionListQuery.safeParse({ limit })

  expect(parsed.success).toBe(says === null)
  if (says !== null) expect(parsed.error?.issues[0].message).toMatch(says)
})
