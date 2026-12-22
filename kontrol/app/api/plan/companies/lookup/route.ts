import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { findCompanies } from '@/lib/plan/hubspot'
import { LookupQuery } from '@/lib/plan/schemas'
import { parseQuery } from '@/lib/core/schemas'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.lookupCompanies, async (_account, request) => {
  const query = parseQuery(request.nextUrl.searchParams, LookupQuery)
  return Response.json(await findCompanies(getDb(), query.q, query.limit))
})
