import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { NotFoundError } from '@/lib/core/errors'
import { renameSource } from '@/lib/plan/links'
import { resolveSourceId } from '@/lib/plan/merge'
import { NameBody } from '@/lib/plan/schemas'
import { parseBody } from '@/lib/core/schemas'
import { getSourceView } from '@/lib/plan/sources'

export const dynamic = 'force-dynamic'

export const GET = endpoint('plan:read', async (_user, _request, ctx: RouteContext<'/api/plan/sources/[id]'>) => {
  const db = getDb()
  const sourceId = await resolveSourceId(db, intParam((await ctx.params).id, 'Source'))
  const view = sourceId === null ? null : await getSourceView(db, sourceId)
  if (!view || 'redirect' in view) throw new NotFoundError('Source not found')
  return Response.json(view)
})

export const PATCH = endpoint('plan:write', async (account, request, ctx: RouteContext<'/api/plan/sources/[id]'>) => {
  const body = await parseBody(request, NameBody)
  const id = intParam((await ctx.params).id, 'Source')
  return Response.json(await renameSource(getDb(), id, body.name, account))
})
