import { fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { beforeEach, expect, it, vi } from 'vitest'

import PositionsTable from '@/components/positions/PositionsTable'
import { topicLabels } from '@/lib/positions/labels'
import type { Position } from '@/lib/positions/schemas'

const { updatePositionAction } = vi.hoisted(() => ({ updatePositionAction: vi.fn() }))
vi.mock('@/app/positions/actions', () => ({ updatePositionAction }))

const day = new Date('2026-12-01T00:00:00Z')
function position(entity_id: string, fields: Partial<Position> = {}): Position {
  return {
    entity_id,
    caption: `Position ${entity_id}`,
    countries: ['dk'],
    subnational_areas: [],
    is_pep: true,
    topics: ['gov.national'],
    dataset: 'dk_pep',
    created_at: day,
    last_seen: day,
    modified_at: null,
    modified_by: null,
    ...fields,
  }
}
const positions = [position('Q1'), position('dk-2', { is_pep: null, topics: [] })]
const byId = new Map(positions.map((p) => [p.entity_id, p]))

function show(locked?: string) {
  render(<PositionsTable positions={positions} territories={{ Q1: 'Denmark', 'dk-2': 'Denmark' }} topicLabels={topicLabels()} locked={locked} />)
}
const press = (...keys: string[]) => keys.forEach((key) => fireEvent.keyDown(document.body, { key }))
const toggle = (id: string, label: string) => screen.getByRole('button', { name: `Position ${id}: ${label}` })

beforeEach(() => {
  updatePositionAction.mockReset()
  updatePositionAction.mockImplementation(async (id: string, changes: object) => ({
    position: { ...byId.get(id)!, ...changes, modified_at: day, modified_by: 'ada@example.org' },
  }))
})

it.each([
  { keys: ['x'], id: 'Q1', changes: { is_pep: false } },
  { keys: ['u'], id: 'Q1', changes: { is_pep: null } },
  { keys: ['2'], id: 'Q1', changes: { topics: ['gov.state'] } },
  { keys: ['1'], id: 'Q1', changes: { topics: [] } },
  { keys: ['G'], id: 'Q1', changes: { topics: ['gov.national', 'gov.religion'] } },
  { keys: ['j', 'x'], id: 'dk-2', changes: { is_pep: true } },
  { keys: ['ArrowDown', 'ArrowDown', 'q'], id: 'dk-2', changes: { topics: ['gov.head'] } },
  { keys: ['j', 'k', 'a'], id: 'Q1', changes: { topics: ['gov.national', 'gov.financial'] } },
])('a key changes the selected row: $keys', async ({ keys, id, changes }) => {
  show()

  press(...keys)

  await waitFor(() => expect(updatePositionAction).toHaveBeenCalledExactlyOnceWith(id, changes))
})

it('a topic changed while another change is travelling is sent with what that one asked for', async () => {
  show()

  press('2', 'q')

  await waitFor(() => expect(updatePositionAction).toHaveBeenCalledTimes(2))
  expect(updatePositionAction.mock.calls.map(([, changes]) => changes)).toEqual([
    { topics: ['gov.state'] },
    { topics: ['gov.state', 'gov.head'] },
  ])
})

it('a change shows at once, a new scope taking the place of the old', async () => {
  updatePositionAction.mockReturnValue(new Promise(() => {}))
  show()

  press('2', 'q')

  expect(toggle('Q1', 'State government')).toHaveAttribute('aria-pressed', 'true')
  expect(toggle('Q1', 'National government')).toHaveAttribute('aria-pressed', 'false')
  expect(toggle('Q1', 'Head of government or state')).toHaveAttribute('aria-pressed', 'true')
})

it('clicking the PEP box steps through pending, yes and no', async () => {
  show()

  fireEvent.click(screen.getByRole('checkbox', { name: 'Position dk-2 is a PEP: Pending' }))
  fireEvent.click(await screen.findByRole('checkbox', { name: 'Position dk-2 is a PEP: PEP' }))
  fireEvent.click(await screen.findByRole('checkbox', { name: 'Position dk-2 is a PEP: Not PEP' }))

  await waitFor(() => expect(updatePositionAction.mock.calls.map((call) => call[1])).toEqual([
    { is_pep: true },
    { is_pep: false },
    { is_pep: null },
  ]))
})

it('a failed save puts the row back and says why', async () => {
  updatePositionAction.mockResolvedValue({ error: 'Account ada may not write position' })
  show()

  press('q')

  expect(await screen.findByRole('alert')).toHaveTextContent('Not saved: Account ada may not write position')
  expect(toggle('Q1', 'Head of government or state')).toHaveAttribute('aria-pressed', 'false')
})

it('a reader can move through the rows but not change them', () => {
  show('Needs the position-editor role')

  press('j', 'x', 'q')

  expect(updatePositionAction).not.toHaveBeenCalled()
  expect(screen.getByRole('row', { selected: true })).toHaveTextContent('Position dk-2')
  expect(toggle('dk-2', 'National government')).toBeDisabled()
  expect(screen.getByLabelText('Selected position')).toHaveTextContent('Needs the position-editor role')
})

it.each([
  { keys: [], opens: 'https://www.wikidata.org/wiki/Q1', buttons: ['Wikidata ↵', 'OpenSanctions'] },
  { keys: ['j'], opens: 'https://www.opensanctions.org/entities/dk-2/', buttons: ['OpenSanctions ↵'] },
])('Enter opens the selected position where it is described: $opens', ({ keys, opens, buttons }) => {
  const open = vi.spyOn(window, 'open').mockReturnValue(null)
  show()

  press(...keys, 'Enter')

  expect(open).toHaveBeenCalledWith(opens, '_blank', 'noopener')
  const bar = within(screen.getByLabelText('Selected position'))
  expect(bar.getAllByRole('link').map((link) => link.textContent?.trim())).toEqual(buttons)
})

it('keys typed into a field are left alone', () => {
  show()
  const field = document.body.appendChild(document.createElement('input'))

  fireEvent.keyDown(field, { key: 'x' })

  expect(updatePositionAction).not.toHaveBeenCalled()
  field.remove()
})
