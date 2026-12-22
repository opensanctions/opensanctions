import { revalidatePath } from 'next/cache'
import type { NextRequest } from 'next/server'
import { authenticate, currentUser } from './auth.ts'
import type { User } from './db.ts'
import { ApiError, NotFoundError } from './errors.ts'

/**
 * Wrap an API route handler: authenticate the bearer token, run the operation, and answer an `ApiError`
 * with its status and `{ error }`.
 */
export function endpoint<Ctx>(
  run: (user: User, request: NextRequest, ctx: Ctx) => Promise<Response>,
): (request: NextRequest, ctx: Ctx) => Promise<Response> {
  return async (request, ctx) => {
    const user = await authenticate(request)
    if (user instanceof Response) return user
    try {
      return await run(user, request, ctx)
    } catch (error) {
      if (error instanceof ApiError) return Response.json({ error: error.message }, { status: error.status })
      throw error
    }
  }
}

/** Run a mutating server action as the signed-in user and refresh every page; an `ApiError` comes back as `{ error }`. */
export async function act<R>(run: (user: User) => Promise<R>): Promise<{ result?: R; error?: string }> {
  const user = await currentUser()
  if (!user) return { error: 'Not signed in' }
  let result: R
  try {
    result = await run(user)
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
