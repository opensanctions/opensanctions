import { endpoint } from '@/lib/core/api'
import { parseQuery } from '@/lib/core/schemas'
import { getZavodDb } from '@/lib/core/zavod'
import { ops } from '@/lib/resolver/openapi'
import { listDecisions } from '@/lib/resolver/read'
import { DecisionListQuery } from '@/lib/resolver/schemas'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.listDecisions, async (_account, request) => {
  const query = parseQuery(request.nextUrl.searchParams, DecisionListQuery)
  const decisions = await listDecisions(await getZavodDb('resolver'), query)
  return Response.json({ limit: query.limit, offset: query.offset, decisions })
})
