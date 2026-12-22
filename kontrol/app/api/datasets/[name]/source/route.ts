import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { moveDataset } from '@/lib/links'
import { MoveBody, parseBody } from '@/lib/schemas'

export const dynamic = 'force-dynamic'

export const PUT = endpoint(async (user, request, ctx: RouteContext<'/api/datasets/[name]/source'>) => {
  const body = await parseBody(request, MoveBody)
  const { name } = await ctx.params
  return Response.json(await moveDataset(getDb(), name, body.source, user))
})
