import { expect, test } from 'vitest'
import { db, makeAccount } from '../../test/fixtures.ts'
import {
  accountBySecret,
  createAccount,
  createJob,
  revokeAccountSecret,
  rotateJobSecret,
  rotateMySecret,
  rotateSecret,
  signIn,
  syncAccount,
  updateAccount,
} from './accounts.ts'

test('signing in creates a reader account once', async () => {
  const first = await signIn(db(), 'ada@example.org')
  await db().updateTable('account').set({ roles: ['data-viewer', 'review-editor'] }).where('id', '=', first.id).execute()

  const again = await signIn(db(), 'ada@example.org')

  expect(first).toMatchObject({ kind: 'user', name: 'ada@example.org', roles: ['plan-viewer', 'data-viewer'] })
  // signing in again changes no roles
  expect(again).toMatchObject({ id: first.id, roles: ['data-viewer', 'review-editor'] })
})

test("rotating replaces an account's secret", async () => {
  const account = await signIn(db(), 'ada@example.org')

  const old = await rotateSecret(db(), account.id)
  const current = await rotateSecret(db(), account.id)

  expect(current).toMatch(/^kontrol_/)
  // the old secret is retired
  expect(await accountBySecret(db(), old)).toBeNull()
  expect(await accountBySecret(db(), current)).toMatchObject({ id: account.id })
})

test('the sync writes as one job account', async () => {
  const first = await syncAccount(db())
  const again = await syncAccount(db())

  expect(first).toMatchObject({ kind: 'job', name: 'sync', email: null })
  // made when first needed, then reused
  expect(again.id).toBe(first.id)
})

test('signing in does not count for a disabled account', async () => {
  const account = await signIn(db(), 'ada@example.org')
  const before = new Date('2026-01-01T00:00:00Z')
  await db().updateTable('account').set({ disabled: true, signed_in_at: before }).where('id', '=', account.id).execute()

  expect(await signIn(db(), 'ada@example.org')).toMatchObject({ disabled: true, signed_in_at: before })
})

test.for([
  { id: 'it cannot give up the role', change: { roles: ['data-viewer'] } },
  { id: 'it cannot be disabled', change: { disabled: true } },
])('the last enabled admin stays one: $id', async ({ change }) => {
  const ada = await makeAccount('ada@example.org', ['data-viewer', 'admin'])
  const grace = await makeAccount('grace@example.org', ['admin'])
  await db().updateTable('account').set({ disabled: true }).where('id', '=', grace.id).execute()

  await expect(updateAccount(db(), ada.id, change)).rejects.toThrow('last enabled admin')

  // an admin beside another is free to
  await updateAccount(db(), grace.id, { disabled: false })
  expect(await updateAccount(db(), ada.id, change)).toMatchObject(change)
})

test.for([
  { id: 'a role nobody defined', kind: 'user' as const, roles: ['data-viewer', 'superuser'], error: 'Unknown role' },
  { id: 'no role at all', kind: 'user' as const, roles: [], error: 'at least one role' },
  { id: 'admin, for a job', kind: 'job' as const, roles: ['data-viewer', 'admin'], error: 'job cannot hold' },
])("an account's roles are checked: $id", async ({ kind, roles, error }) => {
  const existing = await createAccount(db(), { kind, name: kind === 'job' ? 'crawler' : 'ada@example.org', roles: ['data-viewer'] })

  await expect(createAccount(db(), { kind, name: kind === 'job' ? 'indexer' : 'grace@example.org', roles })).rejects.toThrow(error)
  await expect(updateAccount(db(), existing.id, { roles })).rejects.toThrow(error)
})

test.for([
  { id: 'not an email', job: 'bot@example.org' },
  { id: "not the crawlers' own", job: 'zavod' },
  { id: 'not one taken', job: 'sync' },
])("a job's name is its own: $id", async ({ job }) => {
  await syncAccount(db())

  await expect(createJob(db(), { name: job, roles: ['data-viewer'] })).rejects.toThrow()
})

test('a secret is replaced only by who may', async () => {
  const user = await makeAccount()
  const job = await createJob(db(), { name: 'crawler', roles: ['plan-editor'] })

  // a job's by an admin, never by the job
  await expect(rotateMySecret(db(), job)).rejects.toThrow('replaced by an admin')
  // a user's only by the user
  await expect(rotateJobSecret(db(), user.id)).rejects.toThrow('only be revoked')
  const fresh = await rotateJobSecret(db(), job.id)

  expect(await accountBySecret(db(), job.secret)).toBeNull()
  expect(await accountBySecret(db(), fresh)).toMatchObject({ id: job.id })
  expect(await accountBySecret(db(), await rotateMySecret(db(), user))).toMatchObject({ id: user.id })
})

test('revoking leaves an account without a secret', async () => {
  const user = await makeAccount()
  const secret = await rotateSecret(db(), user.id)

  expect(await revokeAccountSecret(db(), user.id)).toMatchObject({ has_secret: false })
  expect(await accountBySecret(db(), secret)).toBeNull()
})
