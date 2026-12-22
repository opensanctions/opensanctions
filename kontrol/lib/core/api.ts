import { revalidatePath } from 'next/cache'
import type { NextRequest } from 'next/server'
import { authenticate, currentAccount } from './auth.ts'
import { require } from './authz.ts'
import type { Permission } from './authz.ts'
import type { Account } from './db.ts'
import { ApiError, NotFoundError } from './errors.ts'

/**
 * Wrap an API route handler: authenticate the bearer secret, refuse an account without the permission, run the
 * operation, and answer an `ApiError` with its status and `{ error }`.
 *
 * The permission is checked before any input is read, so a refusal says nothing about what exists.
 */
export function endpoint<Ctx>(
  permission: Permission,
  run: (account: Account, request: NextRequest, ctx: Ctx) => Promise<Response>,
): (request: NextRequest, ctx: Ctx) => Promise<Response> {
  return async (request, ctx) => {
    const account = await authenticate(request)
    if (account instanceof Response) return account
    try {
      require(account, permission)
      return await run(account, request, ctx)
    } catch (error) {
      if (error instanceof ApiError) return Response.json({ error: error.message }, { status: error.status })
      throw error
    }
  }
}

/**
 * Run a server action that only reads as the signed-in account, refusing one without the permission; an `ApiError`
 * comes back as `{ error }`.
 */
export async function ask<R>(
  permission: Permission,
  run: (account: Account) => Promise<R>,
): Promise<{ result?: R; error?: string }> {
  const account = await currentAccount()
  if (!account) return { error: 'Not signed in' }
  try {
    require(account, permission)
    return { result: await run(account) }
  } catch (error) {
    if (error instanceof ApiError) return { error: error.message }
    throw error
  }
}

/** Run a mutating server action as `ask` does, then refresh every page. */
export async function act<R>(
  permission: Permission,
  run: (account: Account) => Promise<R>,
): Promise<{ result?: R; error?: string }> {
  const outcome = await ask(permission, run)
  if (outcome.error === undefined) revalidatePath('/', 'layout')
  return outcome
}

/** Read an integer path parameter, treating anything else as an unknown `what`. */
export function intParam(value: string, what: string): number {
  const number = Number(value)
  if (!Number.isSafeInteger(number)) throw new NotFoundError(`${what} not found`)
  return number
}
