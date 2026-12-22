import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import Num from '@/components/Num'
import SourceStatus from '@/components/plan/SourceStatus'
import Stamp from '@/components/Stamp'

describe('value parts', () => {
  it.each<[number | null, string | undefined, string]>([
    [83445000, undefined, '83,445,000'],
    [null, undefined, 'unknown'],
    [null, 'none', 'none'],
  ])('shows the number %s as %s', (value, missing, text) => {
    render(<Num value={value} missing={missing} />)
    expect(screen.getByText(text)).toBeInTheDocument()
  })

  it('shows a stamp’s day, with the minute on hover and the machine-readable time', async () => {
    const { container } = render(<Stamp at="2026-12-07T03:00:00Z" />)
    const time = container.querySelector('time')!
    expect(time).toHaveAttribute('datetime', '2026-12-07T03:00:00.000Z')
    expect(time).toHaveTextContent(/^2026-12-07$/)
    fireEvent.mouseOver(time)
    expect(await screen.findByRole('tooltip')).toHaveTextContent('2026-12-07 03:00')
  })

  it.each([
    ['live', 'text-body-secondary'],
    ['pending', 'bg-warning-subtle'],
    ['untracked', 'bg-info-subtle'],
    ['deprecated', 'bg-danger-subtle'],
    ['closed', 'bg-light'],
  ] as const)('shows a %s source muted when healthy, as a pill otherwise', (status, mark) => {
    render(<SourceStatus status={status} />)
    expect(screen.getByText(status)).toHaveClass(mark)
  })
})
