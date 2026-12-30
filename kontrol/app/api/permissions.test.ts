import { NextRequest } from 'next/server'
import { beforeEach, expect, test, vi } from 'vitest'

import { rotateSecret } from '@/lib/core/accounts'
import { ROLE_NAMES, can } from '@/lib/core/authz'
import { operations } from '@/lib/operations'
import { db, makeAccount } from '@/test/fixtures'

type Handler = (request: NextRequest, ctx: { params: Promise<Record<string, string>> }) => Promise<Response>

const routes = import.meta.glob<Record<string, Handler>>('./**/route.ts')
const rows = operations.map((op) => ({ id: `${op.method.toUpperCase()} ${op.path}`, op }))

beforeEach(() => {
  vi.stubGlobal('fetch', () => Promise.reject(new Error('no network in tests')))
})

/** Call an operation's route with nothing but a credential, and return the status it answers with. */
async function call(op: (typeof operations)[number], secret: string | null): Promise<number> {
  const file = './' + op.path.replace('/api/', '').replace(/\{(\w+)\}/g, '[$1]') + '/route.ts'
  const handler = (await routes[file]())[op.method.toUpperCase()]
  const request = new NextRequest(`http://kontrol.test${op.path.replace(/\{\w+\}/g, '1')}`, {
    method: op.method.toUpperCase(),
    headers: secret === null ? {} : { authorization: `Bearer ${secret}` },
  })
  const ctx = { params: Promise.resolve({ id: '1', number: '1', name: 'none', code: 'de', dataset: 'none', key: 'none' }) }
  return handler(request, ctx).then(
    (response) => response.status,
    () => 500,
  )
}

test.for(rows)('an operation refuses a caller without an account: $id', async ({ op }) => {
  expect(await call(op, null)).toBe(401)
})

test.for(rows)("an operation is refused exactly when the caller's roles lack its permission: $id", async ({ op }) => {
  const refused: Record<string, boolean> = {}
  const expected: Record<string, boolean> = {}
  for (const role of ROLE_NAMES) {
    const account = await makeAccount(`${role}@example.org`, [role])
    refused[role] = (await call(op, await rotateSecret(db(), account.id))) === 403
    expected[role] = !can(account, op.permission)
  }
  expect(refused).toEqual(expected)
})
