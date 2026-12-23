import { generateKeyPairSync, sign } from 'node:crypto'
import { afterEach, beforeEach, expect, test, vi } from 'vitest'

const AUDIENCE = '/projects/1/global/backendServices/2'
const ISSUER = 'https://cloud.google.com/iap'
const NOW = Date.parse('2026-01-01T00:00:00Z')
const { privateKey, publicKey } = generateKeyPairSync('ec', { namedCurve: 'P-256' })

let verifyIapAssertion: typeof import('./iap.ts').verifyIapAssertion
let fetchKeys: ReturnType<typeof vi.fn>

beforeEach(async () => {
  vi.useFakeTimers({ toFake: ['Date'], now: NOW })
  fetchKeys = vi.fn(async () => Response.json({ keys: [{ ...publicKey.export({ format: 'jwk' }), kid: 'known' }] }))
  vi.stubGlobal('fetch', fetchKeys)
  vi.resetModules()
  ;({ verifyIapAssertion } = await import('./iap.ts'))
})

afterEach(() => {
  vi.useRealTimers()
})

function assertion(claims: Record<string, unknown> = {}, header: Record<string, unknown> = {}): string {
  const now = NOW / 1000
  const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString('base64url')
  const signed = [
    encode({ alg: 'ES256', kid: 'known', ...header }),
    encode({ iss: ISSUER, aud: AUDIENCE, email: 'ada@example.org', iat: now - 60, exp: now + 540, ...claims }),
  ].join('.')
  const signature = sign('sha256', Buffer.from(signed), { key: privateKey, dsaEncoding: 'ieee-p1363' })
  return `${signed}.${signature.toString('base64url')}`
}

test.for([
  { id: 'a current assertion', claims: {}, header: {}, valid: true },
  { id: 'one that expired within the clock skew', claims: { exp: NOW / 1000 - 20 }, header: {}, valid: true },
  { id: 'one issued ahead of this clock within the skew', claims: { iat: NOW / 1000 + 20 }, header: {}, valid: true },
  { id: 'one that expired', claims: { exp: NOW / 1000 - 60 }, header: {}, valid: false },
  { id: 'one issued in the future', claims: { iat: NOW / 1000 + 60 }, header: {}, valid: false },
  { id: 'one without an issue time', claims: { iat: undefined }, header: {}, valid: false },
  { id: 'one for another audience', claims: { aud: '/projects/1/global/backendServices/3' }, header: {}, valid: false },
  { id: 'one from another issuer', claims: { iss: 'https://accounts.google.com' }, header: {}, valid: false },
  { id: 'one without an email', claims: { email: undefined }, header: {}, valid: false },
  { id: 'one naming an unknown key', claims: {}, header: { kid: 'other' }, valid: false },
  { id: 'one that is not signed with ES256', claims: {}, header: { alg: 'none' }, valid: false },
])('an assertion signs in only when it is valid: $id', async ({ claims, header, valid }) => {
  expect(await verifyIapAssertion(assertion(claims, header), AUDIENCE)).toBe(valid ? 'ada@example.org' : null)
})

test('an assertion with a tampered payload does not sign in', async () => {
  const [header, , signature] = assertion().split('.')
  const payload = Buffer.from(JSON.stringify({ iss: ISSUER, aud: AUDIENCE, email: 'eve@example.org' })).toString('base64url')
  expect(await verifyIapAssertion(`${header}.${payload}.${signature}`, AUDIENCE)).toBeNull()
})

test('the signing keys are fetched once in five minutes', async () => {
  // whatever keys the assertions name
  await Promise.all([verifyIapAssertion(assertion(), AUDIENCE), verifyIapAssertion(assertion({}, { kid: 'other' }), AUDIENCE)])
  await verifyIapAssertion(assertion({}, { kid: 'another' }), AUDIENCE)
  expect(fetchKeys).toHaveBeenCalledTimes(1)
  vi.setSystemTime(NOW + 5 * 60 * 1000 + 1)
  await verifyIapAssertion(assertion({}, { kid: 'other' }), AUDIENCE)
  expect(fetchKeys).toHaveBeenCalledTimes(2)
})

test('a failed key fetch is tried again by the next assertion', async () => {
  fetchKeys.mockResolvedValueOnce(new Response('down', { status: 503 }))
  await expect(verifyIapAssertion(assertion(), AUDIENCE)).rejects.toThrow('Fetching IAP keys failed')
  expect(await verifyIapAssertion(assertion(), AUDIENCE)).toBe('ada@example.org')
})
