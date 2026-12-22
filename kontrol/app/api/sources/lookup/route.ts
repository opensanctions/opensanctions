import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { LookupQuery, parseQuery } from '@/lib/schemas'
import { lookupSources } from '@/lib/sources'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async (_user, request) => {
  const query = parseQuery(request.nextUrl.searchParams, LookupQuery)
  return Response.json(await lookupSources(getDb(), query.q, query.limit))
})
