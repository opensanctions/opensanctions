import { sql } from 'kysely'
import type { Kysely } from 'kysely'

// Reading splits in two, since planning holds customers: whoever read everything as a `viewer` still does.
export async function up(db: Kysely<any>): Promise<void> {
  await sql`
    UPDATE account SET roles = ARRAY['plan-viewer', 'data-viewer'] || array_remove(roles, 'viewer')
    WHERE 'viewer' = ANY(roles)
  `.execute(db)
}

export async function down(): Promise<void> {
  throw new Error('0015_viewer_roles cannot be undone: an account given one of the two roles would read everything again')
}
