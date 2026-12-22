import { revalidatePath } from 'next/cache'
import type { NextRequest } from 'next/server'
import { authenticate, currentAccount } from './auth.ts'
import type { Account } from './db.ts'
import { ApiError, NotFoundError } from './errors.ts'

/**
 * Wrap an API route handler: authenticate the bearer secret, run the operation, and answer an `ApiError`
 * with its status and `{ error }`.
 */
export function endpoint<Ctx>(
  run: (account: Account, request: NextRequest, ctx: Ctx) => Promise<Response>,
): (request: NextRequest, ctx: Ctx) => Promise<Response> {
  return async (request, ctx) => {
    const account = await authenticate(request)
    if (account instanceof Response) return account
    try {
      return await run(account, request, ctx)
    } catch (error) {
      if (error instanceof ApiError) return Response.json({ error: error.message }, { status: error.status })
      throw error
    }
  }
}

/** Run a mutating server action as the signed-in account and refresh every page; an `ApiError` comes back as `{ error }`. */
export async function act<R>(run: (account: Account) => Promise<R>): Promise<{ result?: R; error?: string }> {
  const account = await currentAccount()
  if (!account) return { error: 'Not signed in' }
  let result: R
  try {
    result = await run(account)
  } catch (error) {
    if (error instanceof ApiError) return { error: error.message }
    throw error
  }
  revalidatePath('/', 'layout')
  return { result }
}

/** Read an integer path parameter, treating anything else as an unknown `what`. */
export function intParam(value: string, what: string): number {
  const number = Number(value)
  if (!Number.isSafeInteger(number)) throw new NotFoundError(`${what} not found`)
  return number
}
