import { expect, test } from 'vitest'

import { GET } from './route'

test('the health check answers a caller without an account', async () => {
  const response = await GET()
  expect(response.status).toBe(200)
  expect(await response.json()).toEqual({ status: 'ok' })
})
