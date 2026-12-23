import { expect, test } from 'vitest'
import { db, makeAccount } from '../../test/fixtures.ts'
import { createAccount, digest, rotateSecret } from './accounts.ts'
import { authenticate } from './auth.ts'

const DAY = 24 * 60 * 60 * 1000

function request(authorization: string | null): Request {
  return new Request('http://kontrol.test/api/me', { headers: authorization === null ? {} : { authorization } })
}

test.each([
  { name: 'resolves its account', change: {}, header: (secret: string) => `Bearer ${secret}`, ok: true },
  {
    name: 'still works when its user signed in within two weeks',
    change: { signed_in_at: new Date(Date.now() - 13 * DAY) },
    header: (secret: string) => `Bearer ${secret}`,
    ok: true,
  },
  {
    name: 'is refused once its user has been idle for over two weeks',
    change: { signed_in_at: new Date(Date.now() - 15 * DAY) },
    header: (secret: string) => `Bearer ${secret}`,
    ok: false,
  },
  { name: 'is refused for a disabled account', change: { disabled: true }, header: (secret: string) => `Bearer ${secret}`, ok: false },
  { name: 'is refused when unknown', change: {}, header: () => 'Bearer nobody', ok: false },
  { name: 'is refused when missing', change: {}, header: () => null, ok: false },
])('a bearer secret $name', async ({ change, header, ok }) => {
  const account = await makeAccount()
  const secret = await rotateSecret(db(), account.id)
  if (Object.keys(change).length > 0) await db().updateTable('account').set(change).where('id', '=', account.id).execute()

  const result = await authenticate(request(header(secret)))

  if (ok) expect(result).toMatchObject({ id: account.id, name: account.name })
  else expect(result).toMatchObject({ status: 401 })
})

test("a job's secret works without anyone signing in", async () => {
  const job = await createAccount(db(), { kind: 'job', name: 'crawler', roles: ['data-viewer'] })
  const secret = await rotateSecret(db(), job.id)

  expect(await authenticate(request(`Bearer ${secret}`))).toMatchObject({ id: job.id, kind: 'job' })
})

test('a token from before secrets were hashed still resolves its account', async () => {
  const account = await makeAccount()
  await db().updateTable('account').set({ secret: digest('an-old-unprefixed-token') }).where('id', '=', account.id).execute()

  expect(await authenticate(request('Bearer an-old-unprefixed-token'))).toMatchObject({ id: account.id })
})
