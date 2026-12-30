import { fireEvent, render, screen } from '@testing-library/react'
import { expect, test } from 'vitest'

import Hint from '@/components/Hint'

test.for([
  { id: 'hover', trigger: fireEvent.mouseOver },
  { id: 'focus', trigger: fireEvent.focus },
])('a hint shows its text as a tooltip: on $id', async ({ trigger }) => {
  render(
    <Hint text="Open tenure">
      <button type="button">Edit</button>
    </Hint>,
  )
  expect(screen.queryByRole('tooltip')).toBeNull()
  trigger(screen.getByRole('button'))
  expect(await screen.findByRole('tooltip')).toHaveTextContent('Open tenure')
})
