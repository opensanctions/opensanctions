import { fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, test } from 'vitest'

import ClusterTable, { type ClusterRow } from '@/components/resolver/ClusterTable'
import type { StatementRow } from '@/lib/resolver/display'

function statement(entity_id: string, value: string, fields: Partial<StatementRow> = {}): StatementRow {
  return { id: `${entity_id}:${value}`, entity_id, canonical_id: 'Q1', prop: 'name', label: 'name', prop_type: 'name', schema: 'Person', value, original_value: null, dataset: 'xx_list', origin: null, lang: null, external: false, first_seen: null, last_seen: null, ...fields }
}

function row(id: string, depth: number, fields: Partial<ClusterRow> = {}): ClusterRow {
  const decision = depth === 0 ? null : { id: depth, target: 'Q1', source: id, judgement: 'positive' as const, user: 'ada@example.org', created_at: '2025-06-02T03:11:45', deleted_at: null, other_id: null, other_canonical_id: null }
  const member = { id, statements: 1, schemata: ['Person'], datasets: ['xx_list'], first_seen: null, last_seen: null, loaded_as: ['Q1'] }
  return { id, depth, decision, again: false, dimmed: false, statements: [statement(id, `Name of ${id}`)], member, note: '', stale: [], ...fields }
}

const ROWS = [
  row('Q1', 0, { note: 'canonical', member: { id: 'Q1', statements: 4, schemata: ['Person'], datasets: ['wikidata', 'wd_peps', 'wd_categories'], first_seen: null, last_seen: null, loaded_as: ['Q1'] } }),
  row('a-1', 1, { statements: [statement('a-1', 'Ada', { original_value: 'ADA' }), statement('a-1', 'Q5', { prop: 'holder', label: 'holder', prop_type: 'entity' })] }),
  row('b-1', 1, { stale: ['Q9'], statements: [], member: { id: 'b-1', statements: 0, schemata: [], datasets: [], first_seen: null, last_seen: null, loaded_as: ['Q9'] } }),
  row('NK-abc', 1, { statements: [], note: 'connector' }),
  row('a-1', 2, { again: true, statements: [] }),
]

const show = (open: boolean, rows = ROWS) => render(<ClusterTable rows={rows} open={open} />)
const opener = (id: string) => screen.getByRole('button', { name: `Statements of ${id}` })
const shown = () => screen.queryAllByRole('table', { name: /^Statements of/ }).map((table) => table.getAttribute('aria-label'))

afterEach(() => {
  window.location.hash = ''
})

test('each line opens and closes on its own', () => {
  show(false)
  // lines start as the page asks
  expect(shown()).toEqual([])

  fireEvent.click(opener('a-1'))
  expect(shown()).toEqual(['Statements of a-1'])
  expect(opener('a-1')).toHaveAttribute('aria-expanded', 'true')

  fireEvent.click(opener('a-1'))
  expect(shown()).toEqual([])
})

test('expand all and collapse all set every line', () => {
  show(true)
  expect(shown()).toEqual(['Statements of Q1', 'Statements of a-1'])

  // whatever was opened by hand
  fireEvent.click(opener('Q1'))
  fireEvent.click(screen.getByRole('button', { name: 'Collapse all' }))
  expect(shown()).toEqual([])

  fireEvent.click(screen.getByRole('button', { name: 'Expand all' }))
  expect(shown()).toEqual(['Statements of Q1', 'Statements of a-1'])
})

test("the line the URL's fragment names is selected and open", () => {
  window.location.hash = '#a-1'
  show(false)

  expect(shown()).toEqual(['Statements of a-1'])
  expect(document.getElementById('a-1')).toHaveClass('table-active')
  expect(document.getElementById('Q1')).not.toHaveClass('table-active')
})

test('a line says what its record is', () => {
  show(true)

  // only a record with something to show can be opened
  expect(screen.queryByRole('button', { name: 'Statements of NK-abc' })).toBeNull()
  expect(document.getElementById('NK-abc')).toHaveTextContent('connector')
  expect(document.getElementById('b-1')).toHaveTextContent('stale')
  expect(document.getElementById('b-1')).toHaveTextContent('none')
  expect(document.getElementById('NK-abc')).not.toHaveTextContent('none')
  expect(screen.getByRole('table', { name: 'Statements of a-1' })).toHaveTextContent('Person')
  expect(screen.getByRole('table', { name: 'Statements of a-1' })).toHaveTextContent('xx_list')
  expect(screen.getByRole('button', { name: 'Copy a-1' })).toBeInTheDocument()
  expect(screen.getByText(/loaded as part of/)).toHaveTextContent('Q9')
  expect(screen.getByText('also here, listed above')).toBeInTheDocument()
  expect(screen.getByRole('link', { name: 'Q5' })).toHaveAttribute('href', '/resolver/Q5')
})
