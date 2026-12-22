import { endpoint, intParam } from '@/lib/api'
import { getDb } from '@/lib/db'
import { NotFoundError } from '@/lib/errors'
import { resolveSourceId } from '@/lib/merge'
import { LimitQuery, parseQuery } from '@/lib/schemas'
import { similarSources } from '@/lib/sources'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async (_user, request, ctx: RouteContext<'/api/sources/[id]/similar'>) => {
  const query = parseQuery(request.nextUrl.searchParams, LimitQuery)
  const db = getDb()
  const sourceId = await resolveSourceId(db, intParam((await ctx.params).id, 'Source'))
  const sources = sourceId === null ? null : await similarSources(db, sourceId, query.limit)
  if (!sources) throw new NotFoundError('Source not found')
  return Response.json(sources)
})
