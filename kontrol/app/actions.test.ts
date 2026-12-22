import { expect, test, vi } from 'vitest'

import * as accountActions from '@/app/account/actions'
import * as accountsActions from '@/app/accounts/actions'
import * as planActions from '@/app/plan/actions'
import * as positionsActions from '@/app/positions/actions'
import { require } from '@/lib/core/authz'
import { makeAccount } from '@/test/fixtures'

vi.mock('@/lib/core/authz', async (original) => {
  const actual = await original<typeof import('@/lib/core/authz')>()
  return { ...actual, require: vi.fn(actual.require) }
})
vi.mock('@/lib/core/auth', () => ({ currentAccount: () => makeAccount('ada@example.org', ['review-editor']) }))

const signal = { company: '1', source: 1 }

test.each([
  { name: 'syncAction', run: () => planActions.syncAction(), needs: 'plan:write' },
  { name: 'mergeAction', run: () => planActions.mergeAction(1, { sources: [2] }), needs: 'plan:write' },
  { name: 'linkStubAction', run: () => planActions.linkStubAction(1, 2), needs: 'plan:write' },
  { name: 'confirmStubAction', run: () => planActions.confirmStubAction(1), needs: 'plan:write' },
  { name: 'addSignalAction', run: () => planActions.addSignalAction(signal), needs: 'plan:write' },
  { name: 'updateSignalAction', run: () => planActions.updateSignalAction(1, { note: 'x' }), needs: 'plan:write' },
  { name: 'deleteSignalAction', run: () => planActions.deleteSignalAction(1), needs: 'plan:write' },
  { name: 'findCompaniesAction', run: () => planActions.findCompaniesAction('acme'), needs: 'plan:write' },
  { name: 'findSourcesAction', run: () => planActions.findSourcesAction('ofac'), needs: 'plan:read' },
  { name: 'lastRequestedAction', run: () => planActions.lastRequestedAction('1', 1), needs: 'plan:read' },
  { name: 'rotateSecretAction', run: () => accountActions.rotateSecretAction(), needs: 'any' },
  { name: 'createJobAction', run: () => accountsActions.createJobAction({ name: 'bot', roles: ['viewer'] }), needs: 'account:write' },
  { name: 'updateAccountAction', run: () => accountsActions.updateAccountAction(1, { disabled: true }), needs: 'account:write' },
  { name: 'rotateJobSecretAction', run: () => accountsActions.rotateJobSecretAction(1), needs: 'account:write' },
  { name: 'updatePositionAction', run: () => positionsActions.updatePositionAction('Q1', { is_pep: true }), needs: 'position:write' },
  { name: 'revokeSecretAction', run: () => accountsActions.revokeSecretAction(1), needs: 'account:write' },
])('$name asks the signed-in account for $needs before it does anything', async ({ run, needs }) => {
  vi.mocked(require).mockClear()

  await run().catch(() => undefined)

  expect(vi.mocked(require).mock.calls.map(([, permission]) => permission)).toEqual([needs])
  expect(vi.mocked(require).mock.results[0].type).toBe(needs === 'any' ? 'return' : 'throw')
})
