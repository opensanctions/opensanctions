import { expect, test } from 'vitest'
import { viewHref } from './view.ts'

test.for([
  { id: 'no filter is the bare path', params: {}, href: '/positions' },
  { id: 'a filter is a query parameter', params: { q: 'mayor', offset: 50, stub: false }, href: '/positions?q=mayor&offset=50&stub=false' },
  { id: 'several values repeat the key', params: { topic: ['gov.head', 'gov.soe'] }, href: '/positions?topic=gov.head&topic=gov.soe' },
  { id: 'an absent or empty value is left out', params: { q: '', dataset: undefined, topic: [] }, href: '/positions' },
  { id: 'a value is escaped', params: { q: 'a&b c' }, href: '/positions?q=a%26b+c' },
])("a view's URL holds its filters: $id", ({ params, href }) => {
  expect(viewHref('/positions', params)).toBe(href)
})
