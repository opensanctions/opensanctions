import { createHash } from 'node:crypto'
import { expect, test } from 'vitest'
import { getZavodDb } from '../core/zavod.ts'
import { makeReview } from '../../test/fixtures.ts'
import { getReview, listReviews, getNextReview, listReviewDatasets } from './read.ts'
import { ReviewListQuery } from './schemas.ts'

const OLD = '20260501030000-abc'

async function list(query: Record<string, string | undefined> = {}, dataset = 'xx_notices') {
  return listReviews(await getZavodDb('review', 'review_entity'), dataset, ReviewListQuery.parse(query))
}

async function keys(query: Record<string, string | undefined> = {}) {
  return (await list(query)).reviews.map((review) => review.key)
}

/** The order an account is led through keys in. */
function walk(name: string, all: string[]): string[] {
  const place = (key: string) => createHash('md5').update(name + key).digest('hex')
  return [...all].sort((a, b) => (place(a) < place(b) ? -1 : 1))
}

test("counts cover each dataset's latest run", async () => {
  await makeReview('a', { dataset: 'xx_few', accepted: true })
  await makeReview('b', { dataset: 'xx_few' })
  await makeReview('gone', { dataset: 'xx_few', version: OLD })
  await makeReview('b', { dataset: 'xx_few', accepted: true, superseded: true })
  await makeReview('a', { dataset: 'xx_many' })
  await makeReview('b', { dataset: 'xx_many' })
  await makeReview('a', { dataset: 'xx_done', accepted: true })

  // the dataset with most to do comes first
  expect(await listReviewDatasets(await getZavodDb('review', 'review_entity'))).toEqual([
    { dataset: 'xx_many', total: 2, todo: 2, accepted: 0 },
    { dataset: 'xx_few', total: 2, todo: 1, accepted: 1 },
    { dataset: 'xx_done', total: 1, todo: 0, accepted: 1 },
  ])
})

test("the list holds the reviews of the dataset's latest run", async () => {
  await makeReview('done-early', { accepted: true, modified_at: '2026-01-01 00:00:00' })
  await makeReview('todo-late', { modified_at: '2026-03-01 00:00:00' })
  await makeReview('todo-early', { modified_at: '2026-02-01 00:00:00', extracted_data: { names: ['now'] } })
  await makeReview('todo-early', { extracted_data: { names: ['before'] }, superseded: true })
  await makeReview('gone', { version: OLD })
  await makeReview('elsewhere', { dataset: 'xx_other' })

  const page = await list()

  expect(page.total).toBe(3)
  // those to do first, then the longest unchanged
  expect(page.reviews.map((review) => review.key)).toEqual(['todo-early', 'todo-late', 'done-early'])
  // each as it stands now
  expect(page.reviews[0]).toMatchObject({ accepted: false, modified_by: 'zavod', extracted_data: { names: ['now'] } })
  expect(page.reviews[0].modified_at.toISOString()).toBe('2026-02-01T00:00:00.000Z')
})

test('a listed review comes without its source document', async () => {
  await makeReview('a')

  const [row] = (await list()).reviews

  expect(Object.keys(row).sort()).toEqual(
    ['accepted', 'extracted_data', 'key', 'modified_at', 'modified_by', 'source_label', 'source_url'].sort(),
  )
})

test.for([
  { id: 'a word of the source document, in any case', query: { q: 'TREASURY' }, found: ['a'] },
  { id: 'a word of the URL', query: { q: 'lr-100' }, found: ['a'] },
  { id: 'who last changed it', query: { q: 'ada' }, found: ['b'] },
  { id: 'a word of the original extraction only', query: { q: 'Acme' }, found: ['b'] },
  { id: 'a word of the extracted data only', query: { q: 'Bolt' }, found: ['b'] },
  { id: 'every word must appear, in any of them', query: { q: 'bolt ada' }, found: ['b'] },
  { id: 'one word missing finds nothing', query: { q: 'bolt treasury' }, found: [] },
  { id: 'a percent sign is itself', query: { q: '50%' }, found: ['c'] },
  { id: 'to do', query: { status: 'todo' }, found: ['a', 'c'] },
  { id: 'accepted', query: { status: 'accepted' }, found: ['b'] },
  { id: 'filters together', query: { q: 'notice', status: 'todo' }, found: ['c'] },
])('a filter narrows the list: $id', async ({ query, found }) => {
  await makeReview('a', { source_value: 'Order of the Treasury', source_url: 'https://example.org/lr-100' })
  await makeReview('b', {
    accepted: true,
    modified_by: 'ada',
    original_extraction: { names: ['Acme'] },
    extracted_data: { names: ['Bolt'] },
  })
  await makeReview('c', { source_value: 'Notice of a 50% stake' })

  expect((await keys(query)).sort()).toEqual(found)
})

test.for([
  { id: 'oldest change first', sort: 'modified', order: ['done', 'todo-early', 'todo-late'] },
  { id: 'newest change first', sort: '-modified', order: ['todo-late', 'todo-early', 'done'] },
])('the list can be ordered by last change alone: $id', async ({ sort, order }) => {
  await makeReview('todo-late', { modified_at: '2026-03-01 00:00:00' })
  await makeReview('done', { accepted: true, modified_at: '2026-01-01 00:00:00' })
  await makeReview('todo-early', { modified_at: '2026-02-01 00:00:00' })

  expect(await keys({ sort })).toEqual(order)
})

test('a random draw holds matching reviews in an order of its own', async () => {
  for (let n = 10; n < 40; n++) await makeReview(`todo-${n}`)
  await makeReview('done', { accepted: true })

  const drawn = await keys({ sort: 'random', status: 'todo' })

  expect(drawn).not.toEqual(await keys({ status: 'todo' }))
  expect([...drawn].sort()).toEqual(await keys({ status: 'todo' }))
  expect(await keys({ sort: 'random', limit: '5' })).toHaveLength(5)
})

test('pages follow one another without gap or repeat', async () => {
  for (const key of ['d', 'b', 'e', 'a', 'c']) await makeReview(key)

  const pages = [await list({ limit: '2' }), await list({ limit: '2', offset: '2' }), await list({ limit: '2', offset: '4' })]

  expect(pages.map((page) => page.total)).toEqual([5, 5, 5])
  // reviews changed at once come in key order
  expect(pages.map((page) => page.reviews.map((review) => review.key))).toEqual([['a', 'b'], ['c', 'd'], ['e']])
})

test('a dataset without reviews has an empty list', async () => {
  await makeReview('a')

  expect(await list({}, 'xx_none')).toEqual({ total: 0, reviews: [] })
})

test.for([
  { id: 'asked for by the latest run', version: undefined, current: true },
  { id: 'no longer asked for', version: OLD, current: false },
])('a review is read whole, with the entities made from it in its own run: $id', async ({ version, current }) => {
  await makeReview('a', { version, entities: ['xx-2', 'xx-1'], extracted_data: { names: ['now'] }, original_extraction: { names: ['first'] } })
  await makeReview('latest')
  await makeReview('a', { dataset: 'xx_other', entities: ['xx-other'] })

  const review = await getReview(await getZavodDb('review', 'review_entity'), 'xx_notices', 'a')

  expect(review).toMatchObject({
    key: 'a',
    dataset: 'xx_notices',
    source_value: 'Notice about a',
    source_mime_type: 'text/plain',
    extraction_schema: { required: ['names'] },
    original_extraction: { names: ['first'] },
    extracted_data: { names: ['now'] },
    origin: 'gpt-test',
    current,
    related_entities: ['xx-1', 'xx-2'],
  })
})

test.for([
  { id: 'an unknown key', dataset: 'xx_notices', key: 'nope' },
  { id: 'a key of another dataset', dataset: 'xx_other', key: 'a' },
  { id: 'a key with only superseded versions', dataset: 'xx_notices', key: 'old' },
])('a review that does not stand is not found: $id', async ({ dataset, key }) => {
  await makeReview('a')
  await makeReview('old', { superseded: true })

  await expect(getReview(await getZavodDb('review', 'review_entity'), dataset, key)).rejects.toMatchObject({ status: 404 })
})

test.for([{ id: 'ada' }, { id: 'bob' }])("the next review follows the account's own order: $id", async ({ id: name }) => {
  const all = ['a', 'b', 'c', 'd', 'e']
  for (const key of all) await makeReview(key)
  const order = walk(name, all)

  const next = []
  for (const key of [undefined, ...order]) next.push(await getNextReview(await getZavodDb('review', 'review_entity'), 'xx_notices', key, { name }))

  // from its start, and round again
  expect(next).toEqual([...order, order[0]])
})

test('the next review is one still to do in the latest run', async () => {
  const all = ['a', 'b', 'c', 'd', 'e', 'f']
  const [from, accepted, gone, superseded, other, next] = walk('ada', all)
  await makeReview(from, { accepted: true })
  await makeReview(accepted, { accepted: true })
  await makeReview(gone, { version: OLD })
  await makeReview(superseded, { accepted: true })
  await makeReview(superseded, { superseded: true })
  await makeReview(other, { dataset: 'xx_other' })
  await makeReview(next)

  expect(await getNextReview(await getZavodDb('review', 'review_entity'), 'xx_notices', from, { name: 'ada' })).toBe(next)
})

test('there is no next review when none is left to do', async () => {
  await makeReview('a', { accepted: true })

  expect(await getNextReview(await getZavodDb('review', 'review_entity'), 'xx_notices', 'a', { name: 'ada' })).toBeNull()
})
