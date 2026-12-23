import { createHash, randomBytes } from 'node:crypto'
import { sql } from 'kysely'
import type { Kysely } from 'kysely'
import { ADMIN, ROLES, USER_ROLES, permissionsOf } from './authz.ts'
import type { Account, AccountKind, Database } from './db.ts'
import { ApiError, ConflictError, ForbiddenError, NotFoundError } from './errors.ts'
import type { AccountView, Me } from './schemas.ts'

export const SECRET_PREFIX = 'kontrol_'
const SYNC_JOB = 'sync'
// zavod writes this into `modified_by` for what a crawler did; a job writing beside it must not pass for one.
const CRAWLER_NAME = 'zavod'
// The advisory lock under which admin is granted or taken away, so two changes cannot both remove the last one.
const ADMIN_LOCK = 0x6b6f6e74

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

const VIEW_COLUMNS = [...ACCOUNT_COLUMNS, sql<boolean>`secret IS NOT NULL`.as('has_secret')] as const

/** Refuse roles an account of this kind cannot hold: none at all, unknown ones, and `admin` for a job. */
function checkRoles(kind: AccountKind, roles: string[]): string[] {
  const unknown = roles.filter((role) => !(role in ROLES))
  if (unknown.length > 0) throw new ApiError(`Unknown role: ${unknown.join(', ')}`)
  if (roles.length === 0) throw new ApiError('An account needs at least one role')
  if (kind === 'job' && roles.includes(ADMIN)) throw new ApiError('A job cannot hold the admin role')
  return [...new Set(roles)]
}

/**
 * Return the user with this email, creating them to read every area on first sign-in, and record that they signed in now.
 *
 * A disabled account is returned as it is: signing in does not count for it.
 */
export async function signIn(db: Kysely<Database>, email: string): Promise<Account> {
  return db
    .insertInto('account')
    .values({ kind: 'user', name: email, email, roles: USER_ROLES, signed_in_at: sql`now()` })
    .onConflict((oc) => oc.column('email').doUpdateSet({ signed_in_at: sql`CASE WHEN account.disabled THEN account.signed_in_at ELSE now() END` }),
    )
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
  const name = input.name.trim()
  if (name === '') throw new ApiError('An account needs a name')
  if (input.kind === 'job' && name.includes('@')) throw new ApiError('A job name must not look like an email')
  if (input.kind === 'job' && name === CRAWLER_NAME) throw new ApiError(`A job cannot be named ${CRAWLER_NAME}`)
  const roles = checkRoles(input.kind, input.roles)
  const created = await db
    .insertInto('account')
    .values({
      kind: input.kind,
      name,
      email: input.kind === 'user' ? name : null,
      roles,
    })
    .onConflict((oc) => oc.doNothing())
    .returning(ACCOUNT_COLUMNS)
    .executeTakeFirst()
  if (!created) throw new ConflictError(`Account ${name} already exists`)
  return created
}

/** List every account for an admin, enabled ones first, then by name. */
export async function listAccounts(db: Kysely<Database>): Promise<AccountView[]> {
  return db.selectFrom('account').select(VIEW_COLUMNS).orderBy('disabled').orderBy('name').execute()
}

/** Read one account for an admin. */
export async function getAccount(db: Kysely<Database>, id: number): Promise<AccountView> {
  const account = await db.selectFrom('account').select(VIEW_COLUMNS).where('id', '=', id).executeTakeFirst()
  if (!account) throw new NotFoundError('Account not found')
  return account
}

/** Create a job with its first secret, which is returned this once. */
export async function createJob(
  db: Kysely<Database>,
  input: { name: string; roles: string[] },
): Promise<AccountView & { secret: string }> {
  return db.transaction().execute(async (trx) => {
    const job = await createAccount(trx, { kind: 'job', ...input })
    const secret = await rotateSecret(trx, job.id)
    return { ...job, has_secret: true, secret }
  })
}

/**
 * Replace an account's roles, or disable or enable it; it applies from the account's next request.
 *
 * Refuses a change that would leave no enabled admin, since nobody could then manage accounts.
 */
export async function updateAccount(
  db: Kysely<Database>,
  id: number,
  changes: { roles?: string[]; disabled?: boolean },
): Promise<AccountView> {
  return db.transaction().execute(async (trx) => {
    await sql`SELECT pg_advisory_xact_lock(${sql.lit(ADMIN_LOCK)})`.execute(trx)
    const before = await getAccount(trx, id)
    const roles = changes.roles === undefined ? before.roles : checkRoles(before.kind, changes.roles)
    const after = await trx
      .updateTable('account')
      .set({ roles, disabled: changes.disabled ?? before.disabled, updated_at: sql`now()` })
      .where('id', '=', id)
      .returning(VIEW_COLUMNS)
      .executeTakeFirstOrThrow()
    if (before.roles.includes(ADMIN) && !before.disabled) {
      const admin = await trx
        .selectFrom('account')
        .select('id')
        .where('disabled', '=', false)
        .where(sql<boolean>`${ADMIN} = ANY(roles)`)
        .executeTakeFirst()
      if (!admin) throw new ConflictError(`${before.name} is the last enabled admin`)
    }
    return after
  })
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

/**
 * Replace the caller's own secret. A job may not: its secret is rotated by an admin, so one that leaked cannot
 * make its own successor.
 */
export async function rotateMySecret(db: Kysely<Database>, account: Account): Promise<string> {
  if (account.kind !== 'user') throw new ForbiddenError("A job's secret is replaced by an admin, not by the job")
  return rotateSecret(db, account.id)
}

/**
 * Replace a job's secret as an admin. A user's cannot be replaced by anyone else, or an admin would hold a secret
 * that acts as that person; it can only be revoked.
 */
export async function rotateJobSecret(db: Kysely<Database>, id: number): Promise<string> {
  const account = await getAccount(db, id)
  if (account.kind !== 'job') throw new ApiError("A user's secret can only be revoked; they make a new one themselves")
  return rotateSecret(db, id)
}

/** Take an account's secret away, so nothing can call the API as it until a new one is made. */
export async function revokeAccountSecret(db: Kysely<Database>, id: number): Promise<AccountView> {
  const account = await db
    .updateTable('account')
    .set({ secret: null, updated_at: sql`now()` })
    .where('id', '=', id)
    .returning(VIEW_COLUMNS)
    .executeTakeFirst()
  if (!account) throw new NotFoundError('Account not found')
  return account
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
export async function getMe(db: Kysely<Database>, account: Account): Promise<Me> {
  const { id, kind, name, email, roles } = account
  return { id, kind, name, email, roles, permissions: [...permissionsOf(account)], has_secret: await hasSecret(db, id) }
}
