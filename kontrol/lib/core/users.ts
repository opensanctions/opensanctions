import { randomBytes } from 'node:crypto'
import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import type { Database, User } from './db.ts'

export function generateApiToken(): string {
  return randomBytes(32).toString('base64url')
}

/** Return the user with this email, creating it with a fresh API token if missing. */
export async function ensureUser(db: Kysely<Database>, email: string): Promise<User> {
  await db
    .insertInto('users')
    .values({ email, api_token: generateApiToken() })
    .onConflict((oc) => oc.column('email').doNothing())
    .execute()
  return db.selectFrom('users').selectAll().where('email', '=', email).executeTakeFirstOrThrow()
}

/** Return the user with this email, creating it if missing, and record that they signed in now. */
export async function signIn(db: Kysely<Database>, email: string): Promise<User> {
  return db
    .insertInto('users')
    .values({ email, api_token: generateApiToken() })
    .onConflict((oc) => oc.column('email').doUpdateSet({ signed_in_at: sql`now()` }))
    .returningAll()
    .executeTakeFirstOrThrow()
}
