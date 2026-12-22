import { expect, test } from 'vitest'
import { db } from '../../test/fixtures.ts'
import { accountBySecret, rotateSecret, signIn, syncAccount } from './accounts.ts'

test('signing in makes a viewer the first time and changes no roles after that', async () => {
  const first = await signIn(db(), 'ada@example.org')
  await db().updateTable('account').set({ roles: ['viewer', 'plan-editor'] }).where('id', '=', first.id).execute()

  const again = await signIn(db(), 'ada@example.org')

  expect(first).toMatchObject({ kind: 'user', name: 'ada@example.org', roles: ['viewer'] })
  expect(again).toMatchObject({ id: first.id, roles: ['viewer', 'plan-editor'] })
})

test('rotating gives an account a new secret and retires the old one', async () => {
  const account = await signIn(db(), 'ada@example.org')

  const old = await rotateSecret(db(), account.id)
  const current = await rotateSecret(db(), account.id)

  expect(current).toMatch(/^kontrol_/)
  expect(await accountBySecret(db(), old)).toBeNull()
  expect(await accountBySecret(db(), current)).toMatchObject({ id: account.id })
})

test('the sync writes as one job account, made when first needed', async () => {
  const first = await syncAccount(db())
  const again = await syncAccount(db())

  expect(first).toMatchObject({ kind: 'job', name: 'sync', email: null })
  expect(again.id).toBe(first.id)
})
