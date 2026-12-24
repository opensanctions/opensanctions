import { sql } from 'kysely'
import type { Kysely } from 'kysely'

// Users become accounts: people and jobs, each with roles, and an API secret stored only as its SHA-256 digest.
export async function up(db: Kysely<any>): Promise<void> {
  await sql`ALTER TABLE users RENAME TO account`.execute(db)
  await sql`ALTER SEQUENCE users_id_seq RENAME TO account_id_seq`.execute(db)
  // Read from the catalog, since PostgreSQL 18 and later also name every NOT NULL constraint after the table.
  const constraints = await sql<{ name: string }>`
    SELECT conname AS name FROM pg_constraint
    WHERE conrelid = 'account'::regclass AND starts_with(conname, 'users_') ORDER BY conname
  `.execute(db)
  for (const { name } of constraints.rows) {
    const renamed = `account_${name.slice('users_'.length)}`
    await sql`ALTER TABLE account RENAME CONSTRAINT ${sql.id(name)} TO ${sql.id(renamed)}`.execute(db)
  }

  await db.schema
    .alterTable('account')
    .addColumn('kind', 'text')
    .addColumn('name', 'text')
    .addColumn('secret', 'text')
    .addColumn('roles', sql`text[]`)
    .addColumn('disabled', 'boolean', (c) => c.notNull().defaultTo(false))
    .addColumn('updated_at', 'timestamptz', (c) => c.notNull().defaultTo(sql`now()`))
    .execute()

  await sql`
    UPDATE account SET
      kind = 'user',
      name = email,
      roles = '{viewer,plan-editor}',
      secret = encode(sha256(convert_to(api_token, 'UTF8')), 'hex')
  `.execute(db)

  await db.schema
    .alterTable('account')
    .dropColumn('api_token')
    .alterColumn('email', (c) => c.dropNotNull())
    .alterColumn('signed_in_at', (c) => c.dropNotNull())
    .alterColumn('signed_in_at', (c) => c.dropDefault())
    .alterColumn('kind', (c) => c.setNotNull())
    .alterColumn('name', (c) => c.setNotNull())
    .alterColumn('roles', (c) => c.setNotNull())
    .execute()

  // The author of everything the sync wrote was a user with a made-up address; it is the sync's job account.
  await sql`
    UPDATE account SET kind = 'job', name = 'sync', email = NULL, secret = NULL, signed_in_at = NULL,
      roles = '{plan-editor}'
    WHERE email = 'system@gosplan'
  `.execute(db)

  await sql`
    ALTER TABLE account
      ADD CONSTRAINT account_name_key UNIQUE (name),
      ADD CONSTRAINT account_secret_key UNIQUE (secret),
      ADD CONSTRAINT account_kind_check CHECK (kind IN ('user', 'job')),
      ADD CONSTRAINT account_roles_not_empty CHECK (cardinality(roles) > 0),
      ADD CONSTRAINT account_user_has_email CHECK ((kind = 'user') = (email IS NOT NULL))
  `.execute(db)
}

export async function down(): Promise<void> {
  throw new Error('0013_account cannot be undone: API tokens are not recoverable from their digests')
}
