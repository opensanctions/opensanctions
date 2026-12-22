import { createHash, randomBytes } from 'node:crypto'
import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import type { Account, AccountKind, Database } from './db.ts'
import { ApiError, ConflictError, NotFoundError } from './errors.ts'
import type { Me } from './schemas.ts'

export const SECRET_PREFIX = 'kontrol_'
const SYNC_JOB = 'sync'

/** The columns of an account an operation may see: everything but the secret's digest. */
export const ACCOUNT_COLUMNS = [
  'id',
  'kind',
  'name',
  'email',
  'roles',
  'disabled',
  'signed_in_at',
  'created_at',
  'updated_at',
] as const

function generateSecret(): string {
  return SECRET_PREFIX + randomBytes(32).toString('base64url')
}

/** The form a secret is stored and looked up in; the secret itself is never stored. */
export function digest(secret: string): string {
  return createHash('sha256').update(secret, 'utf8').digest('hex')
}

/** Return the user with this email, creating them as a viewer on first sign-in, and record that they signed in now. */
export async function signIn(db: Kysely<Database>, email: string): Promise<Account> {
  return db
    .insertInto('account')
    .values({ kind: 'user', name: email, email, roles: ['viewer'], signed_in_at: sql`now()` })
    .onConflict((oc) => oc.column('email').doUpdateSet({ signed_in_at: sql`now()` }))
    .returning(ACCOUNT_COLUMNS)
    .executeTakeFirstOrThrow()
}

/** Find the account a bearer secret belongs to, or null. */
export async function accountBySecret(db: Kysely<Database>, secret: string): Promise<Account | null> {
  const account = await db
    .selectFrom('account')
    .select(ACCOUNT_COLUMNS)
    .where('secret', '=', digest(secret))
    .executeTakeFirst()
  return account ?? null
}

/** Find a user by email or a job by name, as an operator names accounts. */
export async function findAccount(db: Kysely<Database>, emailOrName: string): Promise<Account> {
  const account = await db
    .selectFrom('account')
    .select(ACCOUNT_COLUMNS)
    .where((eb) => eb.or([eb('email', '=', emailOrName), eb('name', '=', emailOrName)]))
    .executeTakeFirst()
  if (!account) throw new NotFoundError(`No account ${emailOrName}`)
  return account
}

/** Create an account ahead of its first use: a user by email, or a job by name. */
export async function createAccount(
  db: Kysely<Database>,
  input: { kind: AccountKind; name: string; roles: string[] },
): Promise<Account> {
  if (input.kind === 'job' && input.name.includes('@')) throw new ApiError('A job name must not look like an email')
  const created = await db
    .insertInto('account')
    .values({
      kind: input.kind,
      name: input.name,
      email: input.kind === 'user' ? input.name : null,
      roles: input.roles,
    })
    .onConflict((oc) => oc.doNothing())
    .returning(ACCOUNT_COLUMNS)
    .executeTakeFirst()
  if (!created) throw new ConflictError(`Account ${input.name} already exists`)
  return created
}

/** Replace an account's roles. */
export async function setRoles(db: Kysely<Database>, id: number, roles: string[]): Promise<Account> {
  if (roles.length === 0) throw new ApiError('An account needs at least one role')
  return db
    .updateTable('account')
    .set({ roles, updated_at: sql`now()` })
    .where('id', '=', id)
    .returning(ACCOUNT_COLUMNS)
    .executeTakeFirstOrThrow()
}

/** Give an account a new secret and return it; this is the only time it can be read, and the old one stops working. */
export async function rotateSecret(db: Kysely<Database>, id: number): Promise<string> {
  const secret = generateSecret()
  const { numUpdatedRows } = await db
    .updateTable('account')
    .set({ secret: digest(secret), updated_at: sql`now()` })
    .where('id', '=', id)
    .executeTakeFirst()
  if (Number(numUpdatedRows) === 0) throw new NotFoundError('Account not found')
  return secret
}

/** Say whether an account has a secret, without revealing anything about it. */
export async function hasSecret(db: Kysely<Database>, id: number): Promise<boolean> {
  const row = await db.selectFrom('account').select('id').where('id', '=', id).where('secret', 'is not', null).executeTakeFirst()
  return row !== undefined
}

/** Return the job account that everything the sync writes is attributed to, creating it if missing. */
export async function syncAccount(db: Kysely<Database>): Promise<Account> {
  await db
    .insertInto('account')
    .values({ kind: 'job', name: SYNC_JOB, email: null, roles: ['plan-editor'] })
    .onConflict((oc) => oc.column('name').doNothing())
    .execute()
  return db.selectFrom('account').select(ACCOUNT_COLUMNS).where('name', '=', SYNC_JOB).executeTakeFirstOrThrow()
}

/** Describe an account to itself. */
export async function describeMe(db: Kysely<Database>, account: Account): Promise<Me> {
  const { id, kind, name, email, roles } = account
  return { id, kind, name, email, roles, has_secret: await hasSecret(db, id) }
}
