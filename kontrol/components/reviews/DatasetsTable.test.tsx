import { fireEvent, render, screen } from '@testing-library/react'
import { expect, it } from 'vitest'

import DatasetsTable from '@/components/reviews/DatasetsTable'

const datasets = [
  { dataset: 'us_sec_litigation', total: 10, todo: 4, accepted: 6 },
  { dataset: 'ch_seco_sanctions', total: 3, todo: 0, accepted: 3 },
]

const listed = () => screen.queryAllByRole('link').map((link) => link.textContent)

it.each([
  { name: 'nothing typed lists every dataset', typed: '', shows: ['us_sec_litigation', 'ch_seco_sanctions'] },
  { name: 'part of a name', typed: 'seco', shows: ['ch_seco_sanctions'] },
  { name: 'case and outer spaces are ignored', typed: ' US_ ', shows: ['us_sec_litigation'] },
  { name: 'no match leaves the table empty', typed: 'zz', shows: [] },
])('the filter box narrows the datasets by name: $name', ({ typed, shows }) => {
  render(<DatasetsTable datasets={datasets} />)

  fireEvent.change(screen.getByRole('searchbox', { name: 'Filter datasets' }), { target: { value: typed } })

  expect(listed()).toEqual(shows)
  expect(screen.queryByText('No dataset matches.') !== null).toBe(shows.length === 0)
})
