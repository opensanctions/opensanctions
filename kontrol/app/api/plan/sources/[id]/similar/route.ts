import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { LimitQuery } from '@/lib/plan/schemas'
import { parseQuery } from '@/lib/core/schemas'
import { listSimilarSources } from '@/lib/plan/sources'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.listSimilarSources, async (_account, request, ctx: RouteContext<'/api/plan/sources/[id]/similar'>) => {
  const query = parseQuery(request.nextUrl.searchParams, LimitQuery)
  return Response.json(await listSimilarSources(getDb(), intParam((await ctx.params).id, 'Source'), query.limit))
})
