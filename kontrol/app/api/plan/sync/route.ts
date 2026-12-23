import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { syncPlan } from '@/lib/plan/sync'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const POST = endpoint(ops.syncPlan, async () => Response.json(await syncPlan(getDb())))
