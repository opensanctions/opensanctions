import { sql } from 'kysely'

import { getDb } from '@/lib/core/db'

export const dynamic = 'force-dynamic'

/**
 * Say whether this instance can serve: it is up and reaches kontrol's database.
 *
 * For the platform's startup check and an uptime monitor, which hold no secret, so unlike every other route it
 * answers anyone and is no operation. It says nothing else, and leaves out zavod's database, which kontrol runs
 * without.
 */
export async function GET(): Promise<Response> {
  try {
    await sql`SELECT 1`.execute(getDb())
    return Response.json({ status: 'ok' })
  } catch {
    return Response.json({ status: 'unavailable' }, { status: 503 })
  }
}
