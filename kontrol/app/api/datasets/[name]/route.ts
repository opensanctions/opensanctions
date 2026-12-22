import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { getDataset } from '@/lib/links'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async (_user, _request, ctx: RouteContext<'/api/datasets/[name]'>) => {
  const { name } = await ctx.params
  return Response.json(await getDataset(getDb(), name))
})
