import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { runSync } from '@/lib/sync'

export const dynamic = 'force-dynamic'

export const POST = endpoint(async () => Response.json(await runSync(getDb())))
