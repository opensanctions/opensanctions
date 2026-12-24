import { fireEvent, render, screen } from '@testing-library/react'
import { expect, test, vi } from 'vitest'

import AccountRow from '@/components/accounts/AccountRow'

vi.mock('@/app/accounts/actions', () => ({}))

const base = { id: 1, roles: ['data-viewer'], disabled: false }

test.for([
  { id: 'a job', account: { ...base, kind: 'job' as const, name: 'crawler', has_secret: true }, offers: 'Replace secret…', never: 'Revoke secret…' },
  { id: 'a user with a secret', account: { ...base, kind: 'user' as const, name: 'ada@example.org', has_secret: true }, offers: 'Revoke secret…', never: 'Replace secret…' },
  { id: 'a user without one', account: { ...base, kind: 'user' as const, name: 'ada@example.org', has_secret: false }, offers: 'Change roles…', never: 'Revoke secret…' },
])("$id's menu offers $offers and never $never", async ({ account, offers, never }) => {
  render(
    <table>
      <tbody>
        <AccountRow account={account} you={false} seen={null} secret="active" />
      </tbody>
    </table>,
  )

  fireEvent.click(screen.getByRole('button', { name: `Actions for ${account.name}` }))

  expect(await screen.findByRole('button', { name: offers })).toBeEnabled()
  expect(screen.queryByRole('button', { name: never })).toBeNull()
  expect(screen.queryByRole('button', { name: account.kind === 'job' ? 'Revoke secret…' : 'Replace secret…' })).toBeNull()
})
