import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import Hint from '@/components/Hint'

describe('Hint', () => {
  it.each([
    ['hover', fireEvent.mouseOver],
    ['focus', fireEvent.focus],
  ])('shows its text as a tooltip on %s', async (_, trigger) => {
    render(
      <Hint text="Open tenure">
        <button type="button">Edit</button>
      </Hint>,
    )
    expect(screen.queryByRole('tooltip')).toBeNull()
    trigger(screen.getByRole('button'))
    expect(await screen.findByRole('tooltip')).toHaveTextContent('Open tenure')
  })
})
