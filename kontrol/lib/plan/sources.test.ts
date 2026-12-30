import { sql } from 'kysely'
import { expect, test } from 'vitest'
import { db, makeAccount, makeCompany, makeDataset, makeIssue, makeStub, signalInput, stubTerritories } from '../../test/fixtures.ts'
import { NotFoundError } from '../core/errors.ts'
import { createSource } from './links.ts'
import { confirmSource, mergeSources } from './merge.ts'
import { SourceListQuery } from './schemas.ts'
import { createSignal } from './signals.ts'
import {
  getSource,
  getSourceFacets,
  getUnlinkedDataset,
  listDeliveredDatasets,
  listSimilarSources,
  listSources,
  listUnlinkedDatasets,
  lookupSources,
} from './sources.ts'
import { refreshSources } from './sync.ts'
import { addSourceTerritory } from './territories.ts'

const DAY = 24 * 60 * 60 * 1000
const daysAgo = (days: number) => new Date(Date.now() - days * DAY).toISOString().slice(0, 10)

async function names(query: Record<string, string | string[] | undefined> = {}) {
  const page = await listSources(db(), SourceListQuery.parse(query))
  return { total: page.total, names: page.rows.map((row) => row.name) }
}

/**
 * A live source, a pending one, a stub and a tombstone, each differing in what the list filters and sorts by.
 *
 * Last changed, in order: the stub, the bank, the register, and the tombstone merged into the bank.
 */
async function sources() {
  const account = await makeAccount()
  stubTerritories()
  const bank = (await createSource(db(), 'Central Bank of Narnia', account)).id
  const register = (await createSource(db(), 'Narnia fruit importers register', account)).id
  const stub = await makeStub('Apple growers list', account)
  const gone = (await createSource(db(), 'Narnia bank warnings', account)).id
  await mergeSources(db(), bank, [gone], account)
  await makeDataset('nn_bank', { source_id: bank, published_on: '2026-03-01' })
  await makeDataset('nn_bank_old', { source_id: bank, published_on: '2026-02-01', deprecated: true })
  await makeDataset('nn_apples', { source_id: stub, published_on: '2026-01-01', deprecated: true })
  await makeIssue(1, { source_id: register, labels: ['needs:legal'] })
  await addSourceTerritory(db(), bank, 'de', account)
  await addSourceTerritory(db(), register, 'fr', account)
  await createSignal(db(), signalInput(bank, await makeCompany('1001', 'Example Bank')), account)
  await createSignal(db(), signalInput(register, '1001'), account)
  await createSignal(db(), signalInput(register, await makeCompany('1002', 'Example Fund')), account)
  await refreshSources(db(), [bank, register, stub])
  await sql`
    UPDATE plan_event SET at = CASE source_id
      WHEN ${stub} THEN timestamptz '2025-12-01' WHEN ${bank} THEN timestamptz '2026-01-01'
      WHEN ${register} THEN timestamptz '2026-02-01' WHEN ${gone} THEN timestamptz '2026-03-01' END
  `.execute(db())
  return { account, bank, register, stub, gone }
}

const BANK = 'Central Bank of Narnia'
const REGISTER = 'Narnia fruit importers register'
const STUB = 'Apple growers list'

test('the list holds each unmerged source with its links', async () => {
  await sources()

  const page = await listSources(db(), SourceListQuery.parse({ sort: 'name' }))

  // a tombstone is not listed
  expect(page.rows.map((row) => row.name)).toEqual([STUB, BANK, REGISTER])
  // published is the day its first dataset came out
  expect(page.rows[1]).toMatchObject({ status: 'live', stub: false, signals: 1, published: '2026-02-01', datasets: ['nn_bank', 'nn_bank_old'], issues: [], territories: ['de'] })
  expect(page.rows[2]).toMatchObject({ status: 'pending', signals: 2, published: null, datasets: [], issues: [{ number: 1, labels: ['needs:legal'] }], territories: ['fr'] })
  expect(page.rows[0]).toMatchObject({ status: 'deprecated', stub: true, signals: 0 })
})

test.for([
  { id: 'nothing asked keeps every source', query: {}, found: [BANK, REGISTER, STUB] },
  { id: 'a status', query: { status: 'live' }, found: [BANK] },
  { id: 'any of several statuses', query: { status: ['live', 'pending'] }, found: [BANK, REGISTER] },
  { id: 'only stubs', query: { stub: 'true' }, found: [STUB] },
  { id: 'only sources that are not stubs', query: { stub: 'false' }, found: [BANK, REGISTER] },
  { id: 'a label on a linked issue', query: { label: 'needs:legal' }, found: [REGISTER] },
  { id: 'a territory', query: { territory: 'de' }, found: [BANK] },
  { id: 'any of several territories', query: { territory: ['de', 'fr'] }, found: [BANK, REGISTER] },
  { id: 'a word of the search text, in any case', query: { q: 'NARNIA' }, found: [BANK, REGISTER] },
  { id: 'filters together', query: { status: 'live', territory: 'fr' }, found: [] },
])('a filter narrows the list: $id', async ({ query, found }) => {
  await sources()

  const page = await names(query)

  expect(page.names.sort()).toEqual([...found].sort())
  expect(page.total).toBe(found.length)
})

test.for([
  { id: 'last changed first by default, a merged source counting for its survivor', query: {}, order: [BANK, REGISTER, STUB] },
  { id: 'longest unchanged first', query: { sort: 'updated' }, order: [STUB, REGISTER, BANK] },
  { id: 'by name', query: { sort: 'name' }, order: [STUB, BANK, REGISTER] },
  { id: 'by name, backwards', query: { sort: '-name' }, order: [REGISTER, BANK, STUB] },
  { id: 'most asked for first', query: { sort: '-signals' }, order: [REGISTER, BANK, STUB] },
  { id: 'least asked for first', query: { sort: 'signals' }, order: [STUB, BANK, REGISTER] },
  { id: 'first published first, the unpublished last', query: { sort: 'published' }, order: [STUB, BANK, REGISTER] },
  { id: 'last published first, the unpublished last', query: { sort: '-published' }, order: [BANK, STUB, REGISTER] },
  { id: 'a search ranks by match, then by signals', query: { q: 'narnia' }, order: [REGISTER, BANK] },
  { id: 'a search can be sorted like any list', query: { q: 'narnia', sort: 'name' }, order: [BANK, REGISTER] },
])('the list can be ordered: $id', async ({ query, order }) => {
  await sources()

  expect((await names(query)).names).toEqual(order)
})

test('a page starts at its offset and still counts every match', async () => {
  await sources()

  expect(await names({ sort: 'name', limit: '2', offset: '2' })).toEqual({ total: 3, names: [REGISTER] })
  expect(await names({ sort: 'name', offset: '5' })).toEqual({ total: 3, names: [] })
})

test('the facets count unmerged sources by status, label and territory', async () => {
  await sources()

  const facets = await getSourceFacets(db())

  expect(facets.statuses.sort((a, b) => a.status.localeCompare(b.status))).toEqual([
    { status: 'deprecated', count: 1 },
    { status: 'live', count: 1 },
    { status: 'pending', count: 1 },
  ])
  expect(facets.labels).toEqual([{ name: 'needs:legal', count: 1 }])
  expect(facets.territories).toEqual([{ code: 'de', count: 1 }, { code: 'fr', count: 1 }])
  // with the length of the linking queue and the time of the last sync
  expect(facets.unlinked).toBe(1)
  expect(facets.synced_at).toBeInstanceOf(Date)
})

test('the linking queue holds the datasets whose source is still a stub', async () => {
  const { account, stub } = await sources()
  const later = await makeStub('Pear growers list', account)
  await makeDataset('nn_pears', { source_id: later, first_seen_at: new Date(Date.now() + DAY) })

  const queue = await listUnlinkedDatasets(db(), { limit: 10, offset: 0 })

  // newest in the catalog first
  expect(queue.rows.map((row) => [row.name, row.source_id])).toEqual([['nn_pears', later], ['nn_apples', stub]])
  expect(queue.total).toBe(2)
  expect(await getUnlinkedDataset(db(), 'nn_apples')).toMatchObject({ name: 'nn_apples', source_id: stub, deprecated: true })
  expect(await getUnlinkedDataset(db(), 'nn_bank')).toBeNull()

  // a dataset leaves the queue when its source is confirmed
  await confirmSource(db(), stub, account)
  expect((await listUnlinkedDatasets(db(), { limit: 10, offset: 0 })).rows.map((row) => row.name)).toEqual(['nn_pears'])
})

test.for([
  { id: 'the days asked for', days: 60, found: ['recent'] },
  { id: 'a longer time, newest first', days: 365, found: ['recent', 'earlier'] },
  { id: 'a time too short to reach any', days: 5, found: [] },
])('delivered datasets are those customers asked for, published in the last days: $id', async ({ days, found }) => {
  const account = await makeAccount()
  const asked = (await createSource(db(), 'Asked for', account)).id
  const unasked = (await createSource(db(), 'Nobody asked', account)).id
  await createSignal(db(), signalInput(asked, await makeCompany()), account)
  await makeDataset('recent', { source_id: asked, published_on: daysAgo(10) })
  await makeDataset('earlier', { source_id: asked, published_on: daysAgo(100) })
  await makeDataset('deprecated', { source_id: asked, published_on: daysAgo(10), deprecated: true })
  await makeDataset('unasked', { source_id: unasked, published_on: daysAgo(10) })

  expect((await listDeliveredDatasets(db(), days)).map((dataset) => dataset.name)).toEqual(found)
})

test('a delivered dataset names each customer who asked once', async () => {
  const account = await makeAccount()
  const source = await createSource(db(), 'Asked for', account)
  const company = await makeCompany()
  await createSignal(db(), { ...signalInput(source.id, company), url: 'https://tickets.example/1', requested_on: '2026-01-01' }, account)
  await createSignal(db(), { ...signalInput(source.id, company), requested_on: '2026-02-01' }, account)
  await makeDataset('recent', { source_id: source.id, published_on: daysAgo(10) })

  const [delivered] = await listDeliveredDatasets(db(), 60)

  expect(delivered).toMatchObject({ name: 'recent', source: { id: source.id, name: 'Asked for' }, signals: 2 })
  // with the link of its latest signal that has one
  expect(delivered.customers).toEqual([{ id: company, name: 'Example Bank', url: 'https://tickets.example/1' }])
})

test('a source is read with everything linked to it', async () => {
  const { bank, gone } = await sources()

  const detail = await getSource(db(), bank)

  expect(detail).toMatchObject({
    source: { id: bank, name: BANK, status: 'live', stub: false, published: '2026-02-01' },
    datasets: [{ name: 'nn_bank' }, { name: 'nn_bank_old' }],
    issues: [],
    signals: [{ company: { id: '1001', name: 'Example Bank' } }],
    territories: [{ code: 'de' }],
    merged: [{ id: gone, name: 'Narnia bank warnings' }],
  })
  // its history holds what happened to the sources merged into it
  expect(detail.events.map((event) => event.kind)).toEqual(expect.arrayContaining(['created', 'merged_in', 'merged_away', 'signal_added']))
  await expect(getSource(db(), 9999)).rejects.toThrow(NotFoundError)
})

test('lookup and similar sources match on search text', async () => {
  const account = await makeAccount()
  const bank = await createSource(db(), 'Central Bank of Narnia sanctions', account)
  const debarred = await createSource(db(), 'Narnia central bank debarment', account)
  await createSource(db(), 'Fruit importers register', account)
  const gone = await createSource(db(), 'Narnia central bank warnings', account)
  await mergeSources(db(), debarred.id, [gone.id], account)

  const found = await lookupSources(db(), 'narnia central bank', 10)
  const similar = await listSimilarSources(db(), bank.id, 10)

  // a tombstone is never returned
  expect(found.map((s) => s.id).sort()).toEqual([bank.id, debarred.id])
  expect(similar.map((s) => s.id)).toEqual([debarred.id])
})
