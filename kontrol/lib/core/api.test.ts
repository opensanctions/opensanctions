import { expect, test, vi } from 'vitest'
import { makeAccount } from '../../test/fixtures.ts'
import { act, ask } from './api.ts'
import { ops } from './operations.ts'

vi.mock('next/cache', () => ({ revalidatePath: vi.fn() }))
vi.mock('./auth.ts', () => ({ currentAccount: () => makeAccount('ada@example.org', ['data-viewer']) }))

test.each([
  { name: 'ask', through: ask },
  { name: 'act', through: act },
])('$name runs a server action only for an account holding its operation\'s permission', async ({ through }) => {
  const run = vi.fn(async () => 'done')

  const refused = await through(ops.createJob, run)
  const allowed = await through(ops.getMe, run)

  expect(refused.error).toContain('account')
  expect(allowed).toEqual({ result: 'done' })
  expect(run).toHaveBeenCalledTimes(1)
})
