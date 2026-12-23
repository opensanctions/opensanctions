import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { getSourceFacets } from '@/lib/plan/sources'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.getSourceFacets, async () => Response.json(await getSourceFacets(getDb())))
