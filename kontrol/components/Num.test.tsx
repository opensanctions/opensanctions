import { render, screen } from '@testing-library/react'
import { expect, test } from 'vitest'

import Num from '@/components/Num'

test.for([
  { id: 'grouped by thousands', value: 83445000, missing: undefined, text: '83,445,000' },
  { id: 'unknown when missing', value: null, missing: undefined, text: 'unknown' },
  { id: 'the word given for missing', value: null, missing: 'none', text: 'none' },
])('a number is shown: $id', ({ value, missing, text }) => {
  render(<Num value={value} missing={missing} />)
  expect(screen.getByText(text)).toBeInTheDocument()
})
