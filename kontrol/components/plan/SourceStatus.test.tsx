import { render, screen } from '@testing-library/react'
import { expect, test } from 'vitest'

import SourceStatus from '@/components/plan/SourceStatus'

test.for([
  { id: 'live', colour: 'text-success' },
  { id: 'pending', colour: 'text-warning' },
  { id: 'untracked', colour: 'text-info' },
  { id: 'deprecated', colour: 'text-danger' },
  { id: 'closed', colour: 'text-body-secondary' },
] as const)("a source's status is the word in its status colour: $id", ({ id, colour }) => {
  render(<SourceStatus status={id} />)
  expect(screen.getByText(id)).toHaveClass(colour)
})
