import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import Pager from '@/components/Pager'

const hrefFor = (offset: number) => `/plan/sources?offset=${offset}`

describe('Pager', () => {
  it.each<[number, number, string, string | null, string | null]>([
    [0, 120, '1–50 of 120', null, '/plan/sources?offset=50'],
    [
      50,
      120,
      '51–100 of 120',
      '/plan/sources?offset=0',
      '/plan/sources?offset=100',
    ],
    [100, 120, '101–120 of 120', '/plan/sources?offset=50', null],
    [0, 0, '0 of 0', null, null],
    [200, 120, '0 of 120', '/plan/sources?offset=150', null],
  ])(
    'at offset %i of %i shows %s and links the pages either side',
    (offset, total, range, previous, next) => {
      render(
        <Pager offset={offset} limit={50} total={total} hrefFor={hrefFor} />,
      )
      expect(screen.getByText(range)).toBeInTheDocument()
      for (const [label, href] of [
        ['Previous', previous],
        ['Next', next],
      ] as const) {
        const link = screen.queryByRole('link', { name: label })
        expect(link?.getAttribute('href') ?? null).toBe(href)
      }
    },
  )
})
