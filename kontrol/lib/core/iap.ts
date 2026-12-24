import { createPublicKey, verify } from 'node:crypto'
import type { JsonWebKeyInput, KeyObject } from 'node:crypto'

const IAP_KEYS_URL = 'https://www.gstatic.com/iap/verify/public_key-jwk'
const IAP_ISSUER = 'https://cloud.google.com/iap'
// Google publishes a signing key well before it first signs with it, so keys this old are still complete.
const KEYS_TTL_MS = 5 * 60 * 1000
const KEYS_TIMEOUT_MS = 10 * 1000
// How far this clock and Google's may disagree about when an assertion was issued or expires.
const CLOCK_SKEW_SECONDS = 30

type Keys = Map<string, KeyObject>

let cached: { keys: Promise<Keys>; fetchedAt: number } | null = null

async function fetchIapKeys(): Promise<Keys> {
  const response = await fetch(IAP_KEYS_URL, { cache: 'no-store', signal: AbortSignal.timeout(KEYS_TIMEOUT_MS) })
  if (!response.ok) throw new Error(`Fetching IAP keys failed: ${response.status} ${response.statusText}`)
  const { keys } = (await response.json()) as { keys: (JsonWebKeyInput['key'] & { kid: string })[] }
  return new Map(keys.map((k) => [k.kid, createPublicKey({ key: k, format: 'jwk' })]))
}

/**
 * Return Google's IAP signing keys, fetched at most once in `KEYS_TTL_MS` however many requests ask, so an
 * assertion naming a key that does not exist cannot make kontrol fetch them again.
 */
function iapKeys(): Promise<Keys> {
  if (cached === null || Date.now() - cached.fetchedAt > KEYS_TTL_MS) {
    const loading = { keys: fetchIapKeys(), fetchedAt: Date.now() }
    // A failed fetch is not kept, so the next request tries again.
    loading.keys.catch(() => {
      if (cached === loading) cached = null
    })
    cached = loading
  }
  return cached.keys
}

function decodeSegment(segment: string): Record<string, unknown> {
  return JSON.parse(Buffer.from(segment, 'base64url').toString('utf8'))
}

/** Verify an IAP JWT assertion for the given audience and return the signed-in email, or null if it isn't valid. */
export async function verifyIapAssertion(assertion: string, audience: string): Promise<string | null> {
  const segments = assertion.split('.')
  if (segments.length !== 3) return null
  let header: Record<string, unknown>
  let payload: Record<string, unknown>
  try {
    header = decodeSegment(segments[0])
    payload = decodeSegment(segments[1])
  } catch {
    return null
  }
  if (header.alg !== 'ES256' || typeof header.kid !== 'string') return null
  const key = (await iapKeys()).get(header.kid)
  if (!key) return null
  const signed = verify(
    'sha256',
    Buffer.from(`${segments[0]}.${segments[1]}`),
    { key, dsaEncoding: 'ieee-p1363' },
    Buffer.from(segments[2], 'base64url'),
  )
  const now = Date.now() / 1000
  if (!signed || payload.iss !== IAP_ISSUER || payload.aud !== audience) return null
  if (typeof payload.exp !== 'number' || payload.exp < now - CLOCK_SKEW_SECONDS) return null
  if (typeof payload.iat !== 'number' || payload.iat > now + CLOCK_SKEW_SECONDS) return null
  return typeof payload.email === 'string' ? payload.email : null
}
