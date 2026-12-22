import { revalidatePath } from 'next/cache'
import { notFound } from 'next/navigation'
import type { NextRequest } from 'next/server'
import { authenticate, currentAccount } from './auth.ts'
import { require } from './authz.ts'
import type { Account } from './db.ts'
import { ApiError, NotFoundError } from './errors.ts'
import type { Operation } from './openapi.ts'

/**
 * Wrap the route handler of an operation: authenticate the bearer secret, refuse an account without the
 * operation's permission, run it, and answer an `ApiError` with its status and `{ error }`.
 *
 * The permission is checked before any input is read, so a refusal says nothing about what exists.
 */
export function endpoint<Ctx>(
  operation: Operation,
  run: (account: Account, request: NextRequest, ctx: Ctx) => Promise<Response>,
): (request: NextRequest, ctx: Ctx) => Promise<Response> {
  return async (request, ctx) => {
    const account = await authenticate(request)
    if (account instanceof Response) return account
    try {
      require(account, operation.permission)
      return await run(account, request, ctx)
    } catch (error) {
      if (error instanceof ApiError) return Response.json({ error: error.message }, { status: error.status })
      throw error
    }
  }
}

/**
 * Run a server action as the signed-in account, refusing one without the permission of the operation it stands
 * for; an `ApiError` comes back as `{ error }`.
 *
 * It leaves the rendered pages alone: use it to read, or for a write whose caller shows the result itself.
 */
export async function ask<R>(
  operation: Operation,
  run: (account: Account) => Promise<R>,
): Promise<{ result?: R; error?: string }> {
  const account = await currentAccount()
  if (!account) return { error: 'Not signed in' }
  try {
    require(account, operation.permission)
    return { result: await run(account) }
  } catch (error) {
    if (error instanceof ApiError) return { error: error.message }
    throw error
  }
}

/** Run a mutating server action as `ask` does, then refresh every page. */
export async function act<R>(
  operation: Operation,
  run: (account: Account) => Promise<R>,
): Promise<{ result?: R; error?: string }> {
  const outcome = await ask(operation, run)
  if (outcome.error === undefined) revalidatePath('/', 'layout')
  return outcome
}

/** Read an integer path parameter, treating anything else as an unknown `what`. */
export function intParam(value: string, what: string): number {
  const number = Number(value)
  if (!Number.isSafeInteger(number)) throw new NotFoundError(`${what} not found`)
  return number
}

/** Read for a page: what the operation does not find becomes the 404 page. */
export async function found<R>(read: () => Promise<R>): Promise<R> {
  try {
    return await read()
  } catch (error) {
    if (error instanceof NotFoundError) notFound()
    throw error
  }
}
