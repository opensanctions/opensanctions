import type { Kysely } from 'kysely'

export async function up(db: Kysely<any>): Promise<void> {
  await db.schema
    .alterTable('sources')
    .addColumn('merged_into', 'integer', (c) => c.references('sources.id'))
    .addColumn('merged_by', 'integer', (c) => c.references('users.id'))
    .addColumn('merged_at', 'timestamptz')
    .execute()
}

export async function down(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('sources').dropColumn('merged_at').dropColumn('merged_by').dropColumn('merged_into').execute()
}
