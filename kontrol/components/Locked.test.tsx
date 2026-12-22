import { fireEvent, render, screen } from '@testing-library/react'
import { expect, it } from 'vitest'

import Locked from '@/components/Locked'

it('disables a control the account may not use and says which role it needs', async () => {
  render(
    <>
      <Locked why="Needs the plan-editor role">
        <button type="button">Merge</button>
      </Locked>
      <Locked>
        <button type="button">Sync</button>
      </Locked>
    </>,
  )

  expect(screen.getByRole('button', { name: 'Merge' })).toBeDisabled()
  expect(screen.getByRole('button', { name: 'Sync' })).toBeEnabled()
  fireEvent.mouseOver(screen.getByRole('group'))
  expect(await screen.findByRole('tooltip')).toHaveTextContent('Needs the plan-editor role')
})
