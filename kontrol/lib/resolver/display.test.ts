import { expect, test } from 'vitest'
import type { Judgement } from '../core/nomenklatura.ts'
import { clusterLines, entitySummary, filterLines, fullTime, history, memberNote, notTheSame, recordStatements, shortTime } from './display.ts'
import type { Entity, EntityDecision, Member, Statement } from './schemas.ts'

const NK = 'NK-7mzQbsSNixbSdMGZxAbPjh'
let rowId = 0

function decision(a: string, b: string, judgement: Judgement, created_at: string, fields: Partial<EntityDecision> = {}): EntityDecision {
  return { id: ++rowId, target: a, source: b, judgement, user: 'ada@example.org', created_at, deleted_at: null, other_id: null, other_canonical_id: null, ...fields }
}

function member(id: string, fields: Partial<Member> = {}): Member {
  const stated = { statements: 2, schemata: ['Person'], datasets: [`${id}_list`], loaded_as: ['Q7747'] }
  return { id, first_seen: null, last_seen: null, ...(id.startsWith('NK-') ? { statements: 0, schemata: [], datasets: [], loaded_as: [] } : stated), ...fields }
}

function statement(entity_id: string, prop: string, value: string, dataset = 'xx_list'): Statement {
  return { id: `${dataset}:${entity_id}:${prop}:${value}`, entity_id, canonical_id: 'Q7747', prop, prop_type: 'string', schema: 'Person', value, original_value: null, dataset, origin: null, lang: null, external: false, first_seen: null, last_seen: null }
}

/** A QID over a connector with two records and one unloaded, a chain of two, and a pair that closes a loop. */
function putin(): Entity {
  return {
    id: 'Q7747',
    canonical_id: 'Q7747',
    members: [
      member('Q7747', { datasets: ['wd_peps', 'wikidata'], statements: 3 }),
      member(NK),
      member('old-1', { statements: 0, schemata: [], datasets: [], loaded_as: [] }),
      member('ofac-1'),
      member('gb-hmt-1', { loaded_as: [NK] }),
      member('eu-1'),
      member('ch-1', { schemata: ['LegalEntity'], statements: 1 }),
    ],
    decisions: [
      decision('ofac-1', 'eu-1', 'positive', '2025-07-01T08:00:00'),
      decision('eu-1', 'ch-1', 'positive', '2025-06-04T10:02:19'),
      decision('Q7747', 'eu-1', 'positive', '2025-06-02T03:11:45', { user: 'zavod/xref-auto' }),
      decision('Q7747', 'eu-1', 'negative', '2025-06-01T00:00:00', { deleted_at: '2025-06-02T03:11:45' }),
      decision('Q7747', 'eu-1', 'unsure', '2025-05-30T12:19:31', { deleted_at: '2025-06-01T00:00:00', user: 'ben@example.org' }),
      decision('Q7747', NK, 'positive', '2024-03-11T09:14:02'),
      decision('zz-1', 'gb-hmt-1', 'unsure', '2024-01-17T14:48:27', { other_id: 'zz-1', other_canonical_id: 'zz-1', user: 'ben@example.org' }),
      decision('Q7747', 'ru-1', 'negative', '2023-08-21T08:30:12', { other_id: 'ru-1', other_canonical_id: 'ru-1', user: 'ben@example.org' }),
      decision(NK, 'ru-1', 'positive', '2023-08-19T03:12:40', { other_id: 'ru-1', other_canonical_id: 'ru-1', deleted_at: '2023-08-21T08:29:55' }),
      decision('xx-9', 'ofac-1', 'negative', '2022-03-02T11:06:03', { other_id: 'xx-9', other_canonical_id: 'Q999' }),
      decision('xx-8', 'eu-1', 'negative', '2022-03-02T11:05:40', { other_id: 'xx-8', other_canonical_id: 'Q999' }),
      decision(NK, 'old-1', 'positive', '2022-02-27T09:00:00'),
      decision(NK, 'gb-hmt-1', 'positive', '2022-02-26T17:40:52'),
      decision(NK, 'ofac-1', 'positive', '2022-02-26T17:40:51'),
    ],
  }
}

test('a resolver time is shown as its own text', () => {
  expect(shortTime('2025-06-02T03:11:45.123456')).toBe('2025-06-02 03:11')
  expect(fullTime('2025-06-02T03:11:45.123456')).toBe('2025-06-02 03:11:45.123456 UTC')
})

test('the cluster is a tree under the canonical ID, each positive decision once, a loop as a second line', () => {
  const lines = clusterLines(putin())

  expect(lines.map((line) => `${'  '.repeat(line.depth)}${line.id}${line.again ? ' again' : ''}`)).toEqual([
    'Q7747',
    `  ${NK}`,
    '    old-1',
    '    ofac-1',
    '    gb-hmt-1',
    '  eu-1',
    '    ofac-1 again',
    '    ch-1',
  ])
  expect(lines.map((line) => line.decision?.created_at ?? null)).toEqual([
    null,
    '2024-03-11T09:14:02',
    '2022-02-27T09:00:00',
    '2022-02-26T17:40:51',
    '2022-02-26T17:40:52',
    '2025-06-02T03:11:45',
    '2025-07-01T08:00:00',
    '2025-06-04T10:02:19',
  ])
  const positive = putin().decisions.filter((d) => d.judgement === 'positive' && d.deleted_at === null && d.other_id === null)
  expect(lines.filter((line) => line.decision !== null)).toHaveLength(positive.length)
})

test('an entity of one is a single line', () => {
  const alone: Entity = { id: 'ru-1', canonical_id: 'ru-1', members: [member('ru-1')], decisions: [decision('Q7747', 'ru-1', 'negative', '2023-08-21T08:30:12', { other_id: 'Q7747', other_canonical_id: 'Q7747' })] }

  expect(clusterLines(alone)).toEqual([{ id: 'ru-1', depth: 0, decision: null, again: false }])
  expect(memberNote(alone.members[0], alone)).toEqual({ note: '', stale: ['Q7747'] })
})

test.for([
  { id: 'Q7747', note: 'canonical', stale: [] },
  { id: NK, note: 'connector', stale: [] },
  { id: 'old-1', note: '', stale: [] },
  { id: 'ofac-1', note: '', stale: [] },
  { id: 'gb-hmt-1', note: '', stale: [NK] },
])('a member is noted for what it is, and for statements loaded under another ID: $id', ({ id, note, stale }) => {
  const entity = putin()

  expect(memberNote(entity.members.find((m) => m.id === id)!, entity)).toEqual({ note, stale })
})

test('a generated ID that leads its entity is noted as canonical', () => {
  const entity: Entity = { id: NK, canonical_id: NK, members: [member(NK), member('a-1')], decisions: [decision(NK, 'a-1', 'positive', '2024-01-01T00:00:00')] }

  expect(memberNote(entity.members[0], entity).note).toBe('canonical')
})

test("a record's statements read names first, each property named once per run", () => {
  const rows = recordStatements([
    statement('a', 'topics', 'sanction'),
    statement('a', 'address', 'Moscow'),
    statement('a', 'birthDate', '1952-10-07'),
    statement('a', 'name', 'Vladimir Putin', 'wikidata'),
    statement('a', 'name', 'Putin', 'wikidata'),
    statement('a', 'name', 'Zed', 'us_ofac_sdn'),
    statement('a', 'zipCode', '1'),
    statement('a', 'alias', 'VVP'),
  ])

  expect(rows.map((row) => [row.label, row.value])).toEqual([
    ['name', 'Zed'],
    ['', 'Putin'],
    ['', 'Vladimir Putin'],
    ['alias', 'VVP'],
    ['birthDate', '1952-10-07'],
    ['topics', 'sanction'],
    ['address', 'Moscow'],
    ['zipCode', '1'],
  ])
})

const STATEMENTS = [
  statement('Q7747', 'name', 'Vladimir Putin', 'wikidata'),
  statement('Q7747', 'birthDate', '1952-10-07', 'wikidata'),
  statement('ofac-1', 'name', 'PUTIN', 'us_ofac_sdn'),
  statement('gb-hmt-1', 'name', 'PUTIN', 'gb_hmt_sanctions'),
  statement('ch-1', 'birthDate', '1952', 'ch_seco_sanctions'),
]

test.for([
  { id: 'no filter keeps every line', filter: {}, kept: ['Q7747 2', `${NK} 0`, 'old-1 0', 'ofac-1 1', 'gb-hmt-1 1', 'eu-1 0', 'ofac-1 again 0', 'ch-1 1'] },
  { id: 'a dataset keeps its record and the lines above it', filter: { dataset: 'us_ofac_sdn' }, kept: ['Q7747 0 dimmed', `${NK} 0 dimmed`, 'ofac-1 1'] },
  { id: 'a property keeps every record that has it', filter: { prop: 'birthDate' }, kept: ['Q7747 1', 'eu-1 0 dimmed', 'ch-1 1'] },
  { id: 'both together', filter: { dataset: 'wikidata', prop: 'name' }, kept: ['Q7747 1'] },
  { id: 'nothing matches', filter: { dataset: 'ru_egrul' }, kept: [] },
])('a filter keeps the lines that have a match or lead to one: $id', ({ filter, kept }) => {
  const lines = filterLines(clusterLines(putin()), STATEMENTS, filter)

  expect(lines.map((line) => `${line.id}${line.again ? ' again' : ''} ${line.statements.length}${line.dimmed ? ' dimmed' : ''}`)).toEqual(kept)
})

test('the decisions against an entity are grouped by judgement and by the entity they lead to', () => {
  const groups = notTheSame(putin())

  expect(groups.map((group) => [group.judgement, group.rows.map((row) => [row.otherCanonical, row.lead, row.member, row.other])])).toEqual([
    ['negative', [['Q999', true, 'ofac-1', 'xx-9'], ['Q999', false, 'eu-1', 'xx-8'], ['ru-1', true, 'Q7747', 'ru-1']]],
    ['unsure', [['zz-1', true, 'gb-hmt-1', 'zz-1']]],
  ])
  expect(notTheSame(putin(), { user: 'ben@example.org' }).map((group) => group.rows.length)).toEqual([1, 1])
  expect(notTheSame({ ...putin(), decisions: [] })).toEqual([])
})

test('history folds a replaced decision into the one that replaced it, and marks what was deleted', () => {
  const rows = history(putin())

  expect(rows).toHaveLength(12)
  const changed = rows.find((row) => row.decision.created_at === '2025-06-02T03:11:45')!
  expect([...changed.earlier.map((d) => d.judgement), changed.decision.judgement]).toEqual(['unsure', 'negative', 'positive'])
  expect(changed).toMatchObject({ state: 'live', member: 'Q7747', other: 'eu-1', away: false })
  const deleted = rows.find((row) => row.decision.created_at === '2023-08-19T03:12:40')!
  expect(deleted).toMatchObject({ state: 'deleted', member: NK, other: 'ru-1', away: true, earlier: [] })
  expect(rows.map((row) => row.decision.created_at)).toEqual([...rows.map((row) => row.decision.created_at)].sort().reverse())
})

test.for([
  { id: 'a judgement it has now', filter: { judgement: 'unsure' }, found: 2 },
  { id: 'a judgement it had before', filter: { judgement: 'negative' }, found: 4 },
  { id: 'who made the row shown', filter: { user: 'zavod/xref-auto' }, found: 1 },
  { id: 'what was deleted', filter: { state: 'deleted' }, found: 1 },
  { id: 'what is live', filter: { state: 'live' }, found: 11 },
  { id: 'all three', filter: { judgement: 'negative', user: 'ben@example.org', state: 'live' }, found: 1 },
] as const)('history is narrowed by judgement, user and state: $id', ({ filter, found }) => {
  expect(history(putin(), filter)).toHaveLength(found)
})

test('an entity is summed up by the kind of its ID, its schemata and what its records hold', () => {
  expect(entitySummary(putin())).toEqual({
    kind: 'Wikidata ID',
    schemata: ['LegalEntity', 'Person'],
    records: 6,
    datasets: ['ch-1_list', 'eu-1_list', 'gb-hmt-1_list', 'ofac-1_list', 'wd_peps', 'wikidata'],
    statements: 10,
  })
  expect(entitySummary({ ...putin(), canonical_id: NK }).kind).toBe('generated ID')
  expect(entitySummary({ ...putin(), canonical_id: 'ru-1' }).kind).toBe('source ID')
})
