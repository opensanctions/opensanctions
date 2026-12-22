import { expect, test } from 'vitest'
import { db, makeUser } from '../../test/fixtures.ts'
import { authenticate } from './auth.ts'

const DAY = 24 * 60 * 60 * 1000

test.each([
  { name: 'resolves its user', idleDays: 0, header: (token: string) => `Bearer ${token}`, ok: true },
  { name: 'is refused once its user has been idle', idleDays: 4, header: (token: string) => `Bearer ${token}`, ok: false },
  { name: 'is refused when unknown', idleDays: 0, header: () => 'Bearer nobody', ok: false },
  { name: 'is refused when missing', idleDays: 0, header: () => null, ok: false },
])('a bearer token $name', async ({ idleDays, header, ok }) => {
  const user = await makeUser()
  await db()
    .updateTable('users')
    .set({ signed_in_at: new Date(Date.now() - idleDays * DAY) })
    .where('id', '=', user.id)
    .execute()
  const value = header(user.api_token)
  const request = new Request('http://kontrol.test/api/sources', {
    headers: value === null ? {} : { authorization: value },
  })

  const result = await authenticate(request)

  if (ok) expect(result).toMatchObject({ id: user.id, email: user.email })
  else expect(result).toMatchObject({ status: 401 })
})
