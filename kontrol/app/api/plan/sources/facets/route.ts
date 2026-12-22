import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { sourceFacets } from '@/lib/plan/sources'

export const dynamic = 'force-dynamic'

export const GET = endpoint('plan:read', async () => Response.json(await sourceFacets(getDb())))
