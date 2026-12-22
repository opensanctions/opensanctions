import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { NotFoundError } from '@/lib/core/errors'
import { resolveSourceId } from '@/lib/plan/merge'
import { LimitQuery } from '@/lib/plan/schemas'
import { parseQuery } from '@/lib/core/schemas'
import { similarSources } from '@/lib/plan/sources'

export const dynamic = 'force-dynamic'

export const GET = endpoint('plan:read', async (_user, request, ctx: RouteContext<'/api/plan/sources/[id]/similar'>) => {
  const query = parseQuery(request.nextUrl.searchParams, LimitQuery)
  const db = getDb()
  const sourceId = await resolveSourceId(db, intParam((await ctx.params).id, 'Source'))
  const sources = sourceId === null ? null : await similarSources(db, sourceId, query.limit)
  if (!sources) throw new NotFoundError('Source not found')
  return Response.json(sources)
})
