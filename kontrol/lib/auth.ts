import { headers } from 'next/headers'
import { cache } from 'react'
import type { User } from './db.ts'
import { getDb } from './db.ts'
import { verifyIapAssertion } from './iap.ts'
import { DEV_USER, IAP_AUDIENCE } from './settings.ts'
import { signIn } from './users.ts'

const TOKEN_IDLE_DAYS = 3

/**
 * Resolve the user from an `Authorization: Bearer <token>` header, or return the 401 response to send.
 *
 * A token only works while its user has signed in to the UI within the last `TOKEN_IDLE_DAYS` days, so
 * removing someone from IAP also retires their token.
 */
export async function authenticate(request: Request): Promise<User | Response> {
  const match = request.headers.get('authorization')?.match(/^Bearer\s+(\S+)$/i)
  if (!match) return unauthorized('Missing API token: send it as an `Authorization: Bearer <token>` header.')
  const user = await getDb()
    .selectFrom('users')
    .selectAll()
    .where('api_token', '=', match[1])
    .executeTakeFirst()
  if (!user) return unauthorized('Unknown API token.')
  if (Date.now() - user.signed_in_at.getTime() > TOKEN_IDLE_DAYS * 24 * 60 * 60 * 1000) {
    const base = `${request.headers.get('x-forwarded-proto') ?? 'http'}://${request.headers.get('host')}`
    return unauthorized(
      `API token suspended: ${user.email} has not signed in to kontrol for over ${TOKEN_IDLE_DAYS} days. ` +
        `Ask them to open ${base}/ in a browser and sign in; the same token then works again.`,
    )
  }
  return user
}

function unauthorized(error: string): Response {
  return Response.json({ error }, { status: 401, headers: { 'WWW-Authenticate': 'Bearer error="invalid_token"' } })
}

/**
 * Return the user signed in through IAP, creating their account on first visit and recording the sign-in, or null.
 *
 * Outside production, a request without an IAP header acts as `KONTROL_DEV_USER`.
 */
export const currentUser = cache(async (): Promise<User | null> => {
  const assertion = (await headers()).get('x-goog-iap-jwt-assertion')
  let email: string | null = null
  if (assertion) {
    if (!IAP_AUDIENCE) throw new Error('KONTROL_IAP_AUDIENCE is not set')
    email = await verifyIapAssertion(assertion, IAP_AUDIENCE)
  } else if (process.env.NODE_ENV !== 'production') {
    email = DEV_USER
  }
  return email ? signIn(getDb(), email) : null
})
