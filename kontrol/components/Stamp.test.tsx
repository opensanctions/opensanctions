import { fireEvent, render, screen } from '@testing-library/react'
import { expect, test } from 'vitest'

import Stamp from '@/components/Stamp'

test('a stamp shows its day', async () => {
  const { container } = render(<Stamp at="2026-12-07T03:00:00Z" />)
  const time = container.querySelector('time')!
  expect(time).toHaveTextContent(/^2026-12-07$/)
  // the machine-readable time
  expect(time).toHaveAttribute('datetime', '2026-12-07T03:00:00.000Z')
  // the minute, on hover
  fireEvent.mouseOver(time)
  expect(await screen.findByRole('tooltip')).toHaveTextContent('2026-12-07 03:00')
})
