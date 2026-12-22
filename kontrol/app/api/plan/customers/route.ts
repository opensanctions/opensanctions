import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { listCustomers } from '@/lib/plan/signals'

export const dynamic = 'force-dynamic'

export const GET = endpoint('plan:read', async () => Response.json(await listCustomers(getDb())))
