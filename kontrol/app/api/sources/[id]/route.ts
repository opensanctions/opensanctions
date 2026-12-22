import { endpoint, intParam } from '@/lib/api'
import { getDb } from '@/lib/db'
import { NotFoundError } from '@/lib/errors'
import { renameSource } from '@/lib/links'
import { resolveSourceId } from '@/lib/merge'
import { NameBody, parseBody } from '@/lib/schemas'
import { getSourceView } from '@/lib/sources'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async (_user, _request, ctx: RouteContext<'/api/sources/[id]'>) => {
  const db = getDb()
  const sourceId = await resolveSourceId(db, intParam((await ctx.params).id, 'Source'))
  const view = sourceId === null ? null : await getSourceView(db, sourceId)
  if (!view || 'redirect' in view) throw new NotFoundError('Source not found')
  return Response.json(view)
})

export const PATCH = endpoint(async (user, request, ctx: RouteContext<'/api/sources/[id]'>) => {
  const body = await parseBody(request, NameBody)
  const id = intParam((await ctx.params).id, 'Source')
  return Response.json(await renameSource(getDb(), id, body.name, user))
})
