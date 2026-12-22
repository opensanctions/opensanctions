import { createPublicKey, verify } from 'node:crypto'
import type { JsonWebKeyInput, KeyObject } from 'node:crypto'

const IAP_KEYS_URL = 'https://www.gstatic.com/iap/verify/public_key-jwk'
const IAP_ISSUER = 'https://cloud.google.com/iap'

let iapKeys = new Map<string, KeyObject>()

async function iapKey(kid: string): Promise<KeyObject | undefined> {
  if (!iapKeys.has(kid)) {
    const response = await fetch(IAP_KEYS_URL, { cache: 'no-store' })
    if (!response.ok) throw new Error(`Fetching IAP keys failed: ${response.status} ${response.statusText}`)
    const { keys } = (await response.json()) as { keys: (JsonWebKeyInput['key'] & { kid: string })[] }
    iapKeys = new Map(keys.map((k) => [k.kid, createPublicKey({ key: k, format: 'jwk' })]))
  }
  return iapKeys.get(kid)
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
  const key = await iapKey(header.kid)
  if (!key) return null
  const signed = verify(
    'sha256',
    Buffer.from(`${segments[0]}.${segments[1]}`),
    { key, dsaEncoding: 'ieee-p1363' },
    Buffer.from(segments[2], 'base64url'),
  )
  const now = Date.now() / 1000
  if (!signed || payload.iss !== IAP_ISSUER || payload.aud !== audience) return null
  if (typeof payload.exp !== 'number' || payload.exp < now) return null
  return typeof payload.email === 'string' ? payload.email : null
}
