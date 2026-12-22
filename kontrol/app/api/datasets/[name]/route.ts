import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { getDataset } from '@/lib/datasets/read'
import { ops } from '@/lib/datasets/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.getDataset, async (_account, _request, ctx: RouteContext<'/api/datasets/[name]'>) => {
  const { name } = await ctx.params
  return Response.json(await getDataset(getDb(), name))
})
