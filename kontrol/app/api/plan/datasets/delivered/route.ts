import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { DeliveredQuery } from '@/lib/plan/schemas'
import { parseQuery } from '@/lib/core/schemas'
import { deliveredDatasets } from '@/lib/plan/sources'

export const dynamic = 'force-dynamic'

export const GET = endpoint('plan:read', async (_user, request) => {
  const query = parseQuery(request.nextUrl.searchParams, DeliveredQuery)
  return Response.json(await deliveredDatasets(getDb(), query.days))
})
