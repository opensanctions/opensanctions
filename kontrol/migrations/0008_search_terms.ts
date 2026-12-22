import { sql } from 'kysely'
import type { Kysely } from 'kysely'

export async function up(db: Kysely<any>): Promise<void> {
  // Hostname lines also contribute their dot-separated parts, so `bis.gov` matches a source mentioning BIS.
  await db.schema
    .alterTable('sources')
    .addColumn('search_terms', sql`tsvector`, (c) =>
      c
        .generatedAlwaysAs(
          sql`to_tsvector('english', search_text) || to_tsvector('simple', translate(regexp_replace(search_text, '^(?![a-z0-9-]+(\\.[a-z0-9-]+)+$).*$', '', 'gn'), '.', ' '))`,
        )
        .stored(),
    )
    .execute()
}

export async function down(db: Kysely<any>): Promise<void> {
  await db.schema.alterTable('sources').dropColumn('search_terms').execute()
}
