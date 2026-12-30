import { render, screen } from '@testing-library/react'
import { expect, test, vi } from 'vitest'

import ReviewActions from '@/components/reviews/ReviewActions'

const handlers = { onAccepted: vi.fn(), onReset: vi.fn(), onSave: vi.fn(), onAcceptNext: vi.fn() }
const button = (name: RegExp) => screen.getByRole('button', { name })

test.for([
  { id: 'a draft that can be saved', props: {}, saves: true, resets: true },
  { id: 'a draft with a problem', props: { problem: 'Not valid YAML' }, saves: false, resets: true },
  { id: 'a save on its way', props: { pending: true }, saves: false, resets: false },
  { id: 'an account that may not change reviews', props: { locked: 'Needs review-editor' }, saves: false, resets: false },
])('saving is offered only for a draft that can be saved: $id', ({ props, saves, resets }) => {
  render(<ReviewActions accepted={false} {...handlers} {...props} />)

  expect(button(/^Save/).matches(':enabled')).toBe(saves)
  expect(button(/^Accept and next/).matches(':enabled')).toBe(saves)
  expect(button(/^Reset/).matches(':enabled')).toBe(resets)
})

test('the problem with a draft is said in the strip', () => {
  render(<ReviewActions accepted={false} problem="Not valid YAML" {...handlers} />)

  expect(screen.getByRole('alert').textContent).toBe('Not valid YAML')
})

test.for([
  { id: 'another review to do', skipHref: '/reviews/xx/next', offered: true },
  { id: 'no other review', skipHref: undefined, offered: false },
])('skip is offered only when there is another review: $id', ({ skipHref, offered }) => {
  render(<ReviewActions accepted={false} skipHref={skipHref} {...handlers} />)

  expect(screen.queryByRole('link', { name: 'Skip' })?.getAttribute('href')).toBe(offered ? skipHref : undefined)
})
