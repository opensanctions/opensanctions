import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { runSync } from '@/lib/plan/sync'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const POST = endpoint(ops.sync, async () => Response.json(await runSync(getDb())))
