import { Kysely, PostgresDialect, sql } from 'kysely'
import { Pool } from 'pg'
import { migrate } from './core/migrate.ts'

type AnyDb = Kysely<any>

/** gosplan's tables in an order that satisfies their foreign keys. */
const TABLES = ['users', 'sources', 'datasets', 'issues', 'signals', 'companies', 'aliases', 'territories', 'events']
// A merged source points at its survivor, which is never merged itself: survivors go in first.
const ORDER: Record<string, string> = { sources: 'merged_into IS NOT NULL, id' }
const BATCH = 500

interface CarriedAccount {
  kind: 'user' | 'job'
  name: string
  email: string | null
  secret: string | null
  roles: string[]
  disabled: boolean
  signed_in_at: Date | null
}

export interface CloneResult {
  /** Rows copied, by gosplan table. */
  copied: Record<string, number>
  /** kontrol accounts found in the target before it was replaced and carried over. */
  carried: number
}

function connect(url: string, readOnly = false): AnyDb {
  const options = readOnly ? '-c default_transaction_read_only=on' : undefined
  return new Kysely({ dialect: new PostgresDialect({ pool: new Pool({ connectionString: url, max: 2, options }) }) })
}

async function tableNames(db: AnyDb): Promise<string[]> {
  const { rows } = await sql<{ name: string }>`
    SELECT tablename AS name FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename
  `.execute(db)
  return rows.map((r) => r.name)
}

/** Copy one table's rows across by column name; generated columns are computed again on the other side. */
async function copyTable(source: AnyDb, target: AnyDb, table: string): Promise<number> {
  const { rows: columns } = await sql<{ name: string }>`
    SELECT attname AS name FROM pg_attribute
    WHERE attrelid = ${table}::regclass AND attnum > 0 AND NOT attisdropped AND attgenerated = ''
    ORDER BY attnum
  `.execute(source)
  const list = sql.join(columns.map((c) => sql.id(c.name)))
  const order = sql.raw(ORDER[table] ?? '1')
  const { rows } = await sql<{ row: string }>`
    SELECT row_to_json(t)::text AS row FROM ${sql.id(table)} t ORDER BY ${order}
  `.execute(source)
  for (let i = 0; i < rows.length; i += BATCH) {
    const batch = `[${rows.slice(i, i + BATCH).map((r) => r.row).join(',')}]`
    await sql`
      INSERT INTO ${sql.id(table)} (${list})
      SELECT ${list} FROM jsonb_populate_recordset(NULL::${sql.id(table)}, ${batch}::jsonb)
    `.execute(target)
  }
  return rows.length
}

/** Point every serial column's sequence past the ids that were copied in. */
async function resetSequences(db: AnyDb): Promise<void> {
  const { rows } = await sql<{ tbl: string; col: string; seq: string }>`
    SELECT c.relname AS tbl, a.attname AS col, pg_get_serial_sequence(quote_ident(c.relname), a.attname) AS seq
    FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid
    WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
      AND pg_get_serial_sequence(quote_ident(c.relname), a.attname) IS NOT NULL
  `.execute(db)
  for (const { tbl, col, seq } of rows) {
    await sql`
      SELECT setval(${seq}, greatest((SELECT max(${sql.id(col)}) FROM ${sql.id(tbl)}), 1),
        (SELECT count(*) > 0 FROM ${sql.id(tbl)}))
    `.execute(db)
  }
}

/** Put kontrol's own accounts back after a re-clone: their roles, secret and disabled flag win over the clone's. */
async function restoreAccounts(db: AnyDb, accounts: CarriedAccount[]): Promise<void> {
  for (const account of accounts) {
    const key = account.kind === 'user' ? sql`email = ${account.email}` : sql`kind = 'job' AND name = ${account.name}`
    const updated = await sql`
      UPDATE account SET
        roles = ${account.roles}::text[],
        disabled = ${account.disabled},
        secret = coalesce(${account.secret}, secret),
        signed_in_at = greatest(signed_in_at, ${account.signed_in_at}::timestamptz),
        updated_at = now()
      WHERE ${key}
    `.execute(db)
    if (Number(updated.numAffectedRows ?? 0) > 0) continue
    await sql`
      INSERT INTO account (kind, name, email, secret, roles, disabled, signed_in_at)
      VALUES (${account.kind}, ${account.name}, ${account.email}, ${account.secret}, ${account.roles}::text[],
        ${account.disabled}, ${account.signed_in_at}::timestamptz)
    `.execute(db)
  }
}

/**
 * Make the target database a copy of a gosplan database, brought up to kontrol's schema.
 *
 * Use it to start kontrol from gosplan's data, and again at the switch, when gosplan has taken more writes.
 * gosplan's database is only read. Everything in the target is replaced, except that accounts kontrol already
 * had there keep their roles, secrets and disabled flags; a target that holds tables needs `replace`.
 */
export async function cloneGosplan(
  sourceUrl: string,
  targetUrl: string,
  { replace = false }: { replace?: boolean } = {},
): Promise<CloneResult> {
  const source = connect(sourceUrl, true)
  const target = connect(targetUrl)
  try {
    const applied = await sql<{ name: string }>`SELECT name FROM kysely_migration ORDER BY name`.execute(source)
    const level = applied.rows.at(-1)?.name
    if (!level) throw new Error('The source database has no migrations: is it a gosplan database?')
    if ((await tableNames(source)).includes('account')) {
      throw new Error('The source database is already a kontrol database; clone from gosplan')
    }

    const existing = await tableNames(target)
    if (existing.length > 0 && !replace) {
      throw new Error('The target database is not empty; pass --replace to replace everything in it')
    }
    const carried = existing.includes('account')
      ? (
          await sql<CarriedAccount>`
            SELECT kind, name, email, secret, roles, disabled, signed_in_at FROM account ORDER BY id
          `.execute(target)
        ).rows
      : []
    for (const table of existing) await sql`DROP TABLE IF EXISTS ${sql.id(table)} CASCADE`.execute(target)

    // kontrol carries gosplan's migrations under their names, so this builds the schema the source has.
    await migrate(target, level)
    const copied: Record<string, number> = {}
    for (const table of TABLES) copied[table] = await copyTable(source, target, table)
    await resetSequences(target)

    await migrate(target)
    await restoreAccounts(target, carried)
    return { copied, carried: carried.length }
  } finally {
    await source.destroy()
    await target.destroy()
  }
}
