import { endpoint, intParam } from '@/lib/api'
import { getDb } from '@/lib/db'
import { mergeSources } from '@/lib/merge'
import { MergeBody, parseBody } from '@/lib/schemas'

export const dynamic = 'force-dynamic'

export const POST = endpoint(async (user, request, ctx: RouteContext<'/api/sources/[id]/merge'>) => {
  const id = intParam((await ctx.params).id, 'Source')
  const body = await parseBody(request, MergeBody)
  return Response.json(await mergeSources(getDb(), id, body.sources, user))
})
