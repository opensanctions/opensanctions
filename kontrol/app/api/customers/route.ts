import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { listCustomers } from '@/lib/signals'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async () => Response.json(await listCustomers(getDb())))
