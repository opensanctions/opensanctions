import { sql } from 'kysely'
import type { Kysely } from 'kysely'

// Tables are named by area: `dataset` holds what the catalogs say, and everything planning owns is `plan_…`,
// including the link from a dataset to its source, which used to be columns of the dataset.
const RENAMES: [string, string][] = [
  ['datasets', 'dataset'],
  ['sources', 'plan_source'],
  ['issues', 'plan_issue'],
  ['signals', 'plan_signal'],
  ['companies', 'plan_company'],
  ['aliases', 'plan_alias'],
  ['territories', 'plan_territory'],
  ['events', 'plan_event'],
]

/** Rename a table and every constraint, index and sequence named after it. */
async function renameTable(db: Kysely<any>, from: string, to: string): Promise<void> {
  await sql`ALTER TABLE ${sql.id(from)} RENAME TO ${sql.id(to)}`.execute(db)
  const prefix = `${from}_`
  const renamed = (name: string) => sql.id(`${to}_${name.slice(prefix.length)}`)

  // Renaming a primary key or unique constraint renames its index with it.
  const constraints = await sql<{ name: string }>`
    SELECT conname AS name FROM pg_constraint
    WHERE conrelid = ${to}::regclass AND starts_with(conname, ${prefix}) ORDER BY conname
  `.execute(db)
  for (const { name } of constraints.rows) {
    await sql`ALTER TABLE ${sql.id(to)} RENAME CONSTRAINT ${sql.id(name)} TO ${renamed(name)}`.execute(db)
  }
  const indexes = await sql<{ name: string }>`
    SELECT c.relname AS name FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
    WHERE i.indrelid = ${to}::regclass AND starts_with(c.relname, ${prefix}) ORDER BY c.relname
  `.execute(db)
  for (const { name } of indexes.rows) {
    await sql`ALTER INDEX ${sql.id(name)} RENAME TO ${renamed(name)}`.execute(db)
  }
  const sequences = await sql<{ name: string }>`
    SELECT c.relname AS name FROM pg_depend d JOIN pg_class c ON c.oid = d.objid
    WHERE d.refobjid = ${to}::regclass AND d.deptype = 'a' AND c.relkind = 'S' AND starts_with(c.relname, ${prefix})
    ORDER BY c.relname
  `.execute(db)
  for (const { name } of sequences.rows) {
    await sql`ALTER SEQUENCE ${sql.id(name)} RENAME TO ${renamed(name)}`.execute(db)
  }
}

export async function up(db: Kysely<any>): Promise<void> {
  // No foreign key to the dataset: planning may link a name the catalog does not hold.
  await db.schema
    .createTable('plan_dataset_link')
    .addColumn('dataset', 'text', (c) => c.primaryKey())
    .addColumn('source_id', 'integer', (c) => c.notNull().references('sources.id'))
    .addColumn('linked_by', 'integer', (c) => c.references('account.id'))
    .addColumn('linked_at', 'timestamptz')
    .execute()
  await sql`
    INSERT INTO plan_dataset_link (dataset, source_id, linked_by, linked_at)
    SELECT name, source_id, linked_by, linked_at FROM datasets WHERE source_id IS NOT NULL
  `.execute(db)
  await db.schema.createIndex('plan_dataset_link_source_id_idx').on('plan_dataset_link').column('source_id').execute()
  await db.schema.alterTable('datasets').dropColumn('source_id').dropColumn('linked_by').dropColumn('linked_at').execute()

  for (const [from, to] of RENAMES) await renameTable(db, from, to)
}

export async function down(db: Kysely<any>): Promise<void> {
  for (const [from, to] of RENAMES) await renameTable(db, to, from)

  await db.schema
    .alterTable('datasets')
    .addColumn('source_id', 'integer', (c) => c.references('sources.id'))
    .addColumn('linked_by', 'integer', (c) => c.references('account.id'))
    .addColumn('linked_at', 'timestamptz')
    .execute()
  await sql`
    UPDATE datasets d SET source_id = l.source_id, linked_by = l.linked_by, linked_at = l.linked_at
    FROM plan_dataset_link l WHERE l.dataset = d.name
  `.execute(db)
  await db.schema.createIndex('datasets_source_id_idx').on('datasets').column('source_id').execute()
  await db.schema.dropTable('plan_dataset_link').execute()
}
