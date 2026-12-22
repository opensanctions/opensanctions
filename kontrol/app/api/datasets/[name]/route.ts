import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { getDataset } from '@/lib/datasets/read'

export const dynamic = 'force-dynamic'

export const GET = endpoint('dataset:read', async (_user, _request, ctx: RouteContext<'/api/datasets/[name]'>) => {
  const { name } = await ctx.params
  return Response.json(await getDataset(getDb(), name))
})
