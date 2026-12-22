import { headers } from 'next/headers'
import { cache } from 'react'
import { accountBySecret, signIn } from './accounts.ts'
import type { Account } from './db.ts'
import { getDb } from './db.ts'
import { verifyIapAssertion } from './iap.ts'
import { DEV_USER, IAP_AUDIENCE } from './settings.ts'

const SECRET_IDLE_DAYS = 3

/**
 * Resolve the account from an `Authorization: Bearer <secret>` header, or return the 401 response to send.
 *
 * A user's secret only works while they have signed in to the UI within the last `SECRET_IDLE_DAYS` days, so
 * removing someone from IAP also retires their secret. A job never signs in and is disabled by hand instead.
 */
export async function authenticate(request: Request): Promise<Account | Response> {
  const match = request.headers.get('authorization')?.match(/^Bearer\s+(\S+)$/i)
  if (!match) return unauthorized('Missing API secret: send it as an `Authorization: Bearer <secret>` header.')
  const account = await accountBySecret(getDb(), match[1])
  if (!account) return unauthorized('Unknown API secret.')
  if (account.disabled) return unauthorized(`The account ${account.name} is disabled.`)
  if (account.kind === 'user') {
    const idle = account.signed_in_at === null ? Infinity : Date.now() - account.signed_in_at.getTime()
    if (idle > SECRET_IDLE_DAYS * 24 * 60 * 60 * 1000) {
      const base = `${request.headers.get('x-forwarded-proto') ?? 'http'}://${request.headers.get('host')}`
      return unauthorized(
        `API secret suspended: ${account.name} has not signed in to kontrol for over ${SECRET_IDLE_DAYS} days. ` +
          `Ask them to open ${base}/ in a browser and sign in; the same secret then works again.`,
      )
    }
  }
  return account
}

function unauthorized(error: string): Response {
  return Response.json({ error }, { status: 401, headers: { 'WWW-Authenticate': 'Bearer error="invalid_token"' } })
}

/**
 * Return the account signed in through IAP, creating it on first visit and recording the sign-in; null when nobody
 * is signed in or the account is disabled.
 *
 * Outside production, a request without an IAP header acts as `KONTROL_DEV_USER`.
 */
export const currentAccount = cache(async (): Promise<Account | null> => {
  const assertion = (await headers()).get('x-goog-iap-jwt-assertion')
  let email: string | null = null
  if (assertion) {
    if (!IAP_AUDIENCE) throw new Error('KONTROL_IAP_AUDIENCE is not set')
    email = await verifyIapAssertion(assertion, IAP_AUDIENCE)
  } else if (process.env.NODE_ENV !== 'production') {
    email = DEV_USER
  }
  if (!email) return null
  const account = await signIn(getDb(), email)
  return account.disabled ? null : account
})
