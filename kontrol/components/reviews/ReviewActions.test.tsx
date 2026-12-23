import { render, screen } from '@testing-library/react'
import { expect, it, vi } from 'vitest'

import ReviewActions from '@/components/reviews/ReviewActions'

const handlers = { onAccepted: vi.fn(), onReset: vi.fn(), onSave: vi.fn(), onAcceptNext: vi.fn() }
const button = (name: RegExp) => screen.getByRole('button', { name })

it.each([
  { name: 'a draft that can be saved', props: {}, saves: true, resets: true },
  { name: 'a draft with a problem', props: { problem: 'Not valid YAML' }, saves: false, resets: true },
  { name: 'a save on its way', props: { pending: true }, saves: false, resets: false },
  { name: 'an account that may not change reviews', props: { locked: 'Needs review-editor' }, saves: false, resets: false },
])('saving is offered only for a draft that can be saved: $name', ({ props, saves, resets }) => {
  render(<ReviewActions accepted={false} {...handlers} {...props} />)

  expect(button(/^Save/).matches(':enabled')).toBe(saves)
  expect(button(/^Accept and next/).matches(':enabled')).toBe(saves)
  expect(button(/^Reset/).matches(':enabled')).toBe(resets)
})

it('the problem with a draft is said in the strip', () => {
  render(<ReviewActions accepted={false} problem="Not valid YAML" {...handlers} />)

  expect(screen.getByRole('alert').textContent).toBe('Not valid YAML')
})

it.each([
  { name: 'another review to do', skipHref: '/reviews/xx/next', offered: true },
  { name: 'no other review', skipHref: undefined, offered: false },
])('skip is offered only when there is another review: $name', ({ skipHref, offered }) => {
  render(<ReviewActions accepted={false} skipHref={skipHref} {...handlers} />)

  expect(screen.queryByRole('link', { name: 'Skip' })?.getAttribute('href')).toBe(offered ? skipHref : undefined)
})
