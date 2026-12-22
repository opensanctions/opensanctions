import { headers } from 'next/headers'
import { cache } from 'react'
import { accountBySecret, signIn } from './accounts.ts'
import { can, missingRole } from './authz.ts'
import type { Resource } from './authz.ts'
import type { Account } from './db.ts'
import { getDb } from './db.ts'
import { verifyIapAssertion } from './iap.ts'
import { DEV_USER, IAP_AUDIENCE } from './settings.ts'

export const SECRET_IDLE_DAYS = 14

/** Say whether a user has stayed away from the UI for so long that their secret is suspended; a job's never is. */
export function secretSuspended(account: Pick<Account, 'kind' | 'signed_in_at'>): boolean {
  if (account.kind !== 'user') return false
  const idle = account.signed_in_at === null ? Infinity : Date.now() - account.signed_in_at.getTime()
  return idle > SECRET_IDLE_DAYS * 24 * 60 * 60 * 1000
}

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
  if (secretSuspended(account)) {
    const base = `${request.headers.get('x-forwarded-proto') ?? 'http'}://${request.headers.get('host')}`
    return unauthorized(
      `API secret suspended: ${account.name} has not signed in to kontrol for over ${SECRET_IDLE_DAYS} days. ` +
        `Ask them to open ${base}/ in a browser and sign in; the same secret then works again.`,
    )
  }
  return account
}

function unauthorized(error: string): Response {
  return Response.json({ error }, { status: 401, headers: { 'WWW-Authenticate': 'Bearer error="invalid_token"' } })
}

/**
 * Return the account of whoever IAP signed in, creating it on first visit and recording the sign-in; null when
 * nobody is signed in. A disabled account is returned as it is, so a page can say so.
 *
 * Outside production, a request without an IAP header acts as `KONTROL_DEV_USER`.
 */
export const signedIn = cache(async (): Promise<Account | null> => {
  const assertion = (await headers()).get('x-goog-iap-jwt-assertion')
  let email: string | null = null
  if (assertion) {
    if (!IAP_AUDIENCE) throw new Error('KONTROL_IAP_AUDIENCE is not set')
    email = await verifyIapAssertion(assertion, IAP_AUDIENCE)
  } else if (process.env.NODE_ENV !== 'production') {
    email = DEV_USER
  }
  if (!email) return null
  return signIn(getDb(), email)
})

/** Return the signed-in account that may act: null when nobody is signed in or the account is disabled. */
export async function currentAccount(): Promise<Account | null> {
  const account = await signedIn()
  return account === null || account.disabled ? null : account
}

/**
 * Open a page of a resource to the signed-in account: null when it may not read the resource, else the account
 * and, when it may not write it, the hint the page's write controls show while locked.
 */
export async function pageAccess(resource: Resource): Promise<{ account: Account; locked?: string } | null> {
  const account = await currentAccount()
  if (!account || !can(account, `${resource}:read`)) return null
  return { account, locked: can(account, `${resource}:write`) ? undefined : missingRole(`${resource}:write`) }
}
