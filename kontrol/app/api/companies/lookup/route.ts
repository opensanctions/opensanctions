import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { findCompanies } from '@/lib/hubspot'
import { LookupQuery, parseQuery } from '@/lib/schemas'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async (_user, request) => {
  const query = parseQuery(request.nextUrl.searchParams, LookupQuery)
  return Response.json(await findCompanies(getDb(), query.q, query.limit))
})
