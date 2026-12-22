import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { getDatasetSource, moveDataset } from '@/lib/plan/links'
import { MoveBody } from '@/lib/plan/schemas'
import { parseBody } from '@/lib/core/schemas'

export const dynamic = 'force-dynamic'

export const GET = endpoint('plan:read', async (_user, _request, ctx: RouteContext<'/api/plan/datasets/[name]/source'>) => {
  const { name } = await ctx.params
  return Response.json(await getDatasetSource(getDb(), name))
})

export const PUT = endpoint('plan:write', async (account, request, ctx: RouteContext<'/api/plan/datasets/[name]/source'>) => {
  const body = await parseBody(request, MoveBody)
  const { name } = await ctx.params
  return Response.json(await moveDataset(getDb(), name, body.source, account))
})
