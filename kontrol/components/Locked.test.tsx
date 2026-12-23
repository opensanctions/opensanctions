import { fireEvent, render, screen } from '@testing-library/react'
import { expect, test } from 'vitest'

import Locked from '@/components/Locked'

test('a locked control is disabled', async () => {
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
  // without a reason the control is left alone
  expect(screen.getByRole('button', { name: 'Sync' })).toBeEnabled()
  // the reason names the role it needs
  fireEvent.mouseOver(screen.getByRole('group'))
  expect(await screen.findByRole('tooltip')).toHaveTextContent('Needs the plan-editor role')
})
