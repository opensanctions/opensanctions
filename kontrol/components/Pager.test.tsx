import { render, screen } from '@testing-library/react'
import { expect, test } from 'vitest'

import Pager from '@/components/Pager'

const hrefFor = (offset: number) => `/plan/sources?offset=${offset}`

test.for([
  { id: 'the first page', offset: 0, total: 120, range: '1–50 of 120', previous: null, next: '/plan/sources?offset=50' },
  { id: 'a page in the middle', offset: 50, total: 120, range: '51–100 of 120', previous: '/plan/sources?offset=0', next: '/plan/sources?offset=100' },
  { id: 'the last page', offset: 100, total: 120, range: '101–120 of 120', previous: '/plan/sources?offset=50', next: null },
  { id: 'an empty list', offset: 0, total: 0, range: '0 of 0', previous: null, next: null },
  { id: 'an offset past the end', offset: 200, total: 120, range: '0 of 120', previous: '/plan/sources?offset=150', next: null },
])('the pager shows its range and links the pages either side: $id', ({ offset, total, range, previous, next }) => {
  render(<Pager offset={offset} limit={50} total={total} hrefFor={hrefFor} />)

  expect(screen.getByText(range)).toBeInTheDocument()
  expect(screen.queryByRole('link', { name: 'Previous' })?.getAttribute('href') ?? null).toBe(previous)
  expect(screen.queryByRole('link', { name: 'Next' })?.getAttribute('href') ?? null).toBe(next)
})
