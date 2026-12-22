import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { runSync } from '@/lib/plan/sync'

export const dynamic = 'force-dynamic'

export const POST = endpoint('plan:write', async () => Response.json(await runSync(getDb())))
