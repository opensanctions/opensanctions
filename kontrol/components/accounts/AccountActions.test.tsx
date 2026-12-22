import { render, screen } from '@testing-library/react'
import { expect, it, vi } from 'vitest'

import AccountActions from '@/components/accounts/AccountActions'

vi.mock('@/app/accounts/actions', () => ({}))

const base = { id: 1, roles: ['viewer'], disabled: false }

it.each([
  { name: 'a job', account: { ...base, kind: 'job' as const, name: 'crawler', has_secret: true }, offers: 'Replace secret', never: 'Revoke secret' },
  { name: 'a user with a secret', account: { ...base, kind: 'user' as const, name: 'ada@example.org', has_secret: true }, offers: 'Revoke secret', never: 'Replace secret' },
  { name: 'a user without one', account: { ...base, kind: 'user' as const, name: 'ada@example.org', has_secret: false }, offers: 'Roles', never: 'Revoke secret' },
])('$name is offered $offers and never $never', ({ account, offers, never }) => {
  render(<AccountActions account={account} />)

  expect(screen.getByRole('button', { name: offers })).toBeEnabled()
  expect(screen.queryByRole('button', { name: never })).toBeNull()
})
