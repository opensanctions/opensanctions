import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { DeliveredQuery } from '@/lib/plan/schemas'
import { parseQuery } from '@/lib/core/schemas'
import { listDeliveredDatasets } from '@/lib/plan/sources'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.listDeliveredDatasets, async (_account, request) => {
  const query = parseQuery(request.nextUrl.searchParams, DeliveredQuery)
  return Response.json(await listDeliveredDatasets(getDb(), query.days))
})
