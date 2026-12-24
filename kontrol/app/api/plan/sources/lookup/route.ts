import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { LookupQuery } from '@/lib/plan/schemas'
import { parseQuery } from '@/lib/core/schemas'
import { lookupSources } from '@/lib/plan/sources'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.lookupSources, async (_account, request) => {
  const query = parseQuery(request.nextUrl.searchParams, LookupQuery)
  return Response.json(await lookupSources(getDb(), query.q, query.limit))
})
