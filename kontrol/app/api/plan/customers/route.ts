import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { listCustomers } from '@/lib/plan/signals'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.listCustomers, async () => Response.json(await listCustomers(getDb())))
