import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { DeliveredQuery, parseQuery } from '@/lib/schemas'
import { deliveredDatasets } from '@/lib/sources'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async (_user, request) => {
  const query = parseQuery(request.nextUrl.searchParams, DeliveredQuery)
  return Response.json(await deliveredDatasets(getDb(), query.days))
})
