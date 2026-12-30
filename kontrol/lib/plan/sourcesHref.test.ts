import { expect, test } from 'vitest'
import { SourceListQuery } from './schemas.ts'
import { SOURCES_PAGE_SIZE, nextSort, sourcesHref } from './sourcesHref.ts'

/** A view as the Sources screen reads it from its URL. */
const view = (query: Record<string, string | string[] | undefined>) => SourceListQuery.parse({ limit: String(SOURCES_PAGE_SIZE), ...query })

test.for([
  { id: 'the default view is the bare path', query: {}, href: '/plan/sources' },
  { id: 'another page or page size is kept', query: { limit: '10', offset: '20' }, href: '/plan/sources?limit=10&offset=20' },
  {
    id: 'every filter is kept',
    query: { status: ['live', 'pending'], stub: 'false', q: 'bank', sort: '-signals', label: 'needs:legal', territory: 'de' },
    href: '/plan/sources?status=live&status=pending&stub=false&q=bank&sort=-signals&label=needs%3Alegal&territory=de',
  },
])('the Sources URL is the query that lists the same rows: $id', ({ query, href }) => {
  expect(sourcesHref(view(query))).toBe(href)
  // reading the URL back gives the same view
  expect(sourcesHref(view(Object.fromEntries(groupParams(href))))).toBe(href)
})

/** A URL's query as the route reads it: one value, or a list where a key repeats. */
function groupParams(href: string): Map<string, string | string[]> {
  const params = new URLSearchParams(href.split('?')[1] ?? '')
  return new Map([...new Set(params.keys())].map((key) => [key, params.getAll(key).length > 1 ? params.getAll(key) : params.get(key)!]))
}

test.for([
  { id: 'a name starts ascending', current: undefined, key: 'name', next: 'name' },
  { id: 'any other column starts descending', current: undefined, key: 'signals', next: '-signals' },
  { id: 'the active column flips', current: 'signals', key: 'signals', next: '-signals' },
  { id: 'and flips back', current: '-updated', key: 'updated', next: 'updated' },
  { id: 'another column starts over', current: '-name', key: 'published', next: '-published' },
] as const)('a column header switches the order: $id', ({ current, key, next }) => {
  expect(nextSort(current, key)).toBe(next)
})
