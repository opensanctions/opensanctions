import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { getDatasetSource, setDatasetSource } from '@/lib/plan/links'
import { MoveBody } from '@/lib/plan/schemas'
import { parseBody } from '@/lib/core/schemas'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.getDatasetSource, async (_account, _request, ctx: RouteContext<'/api/plan/datasets/[name]/source'>) => {
  const { name } = await ctx.params
  return Response.json(await getDatasetSource(getDb(), name))
})

export const PUT = endpoint(ops.setDatasetSource, async (account, request, ctx: RouteContext<'/api/plan/datasets/[name]/source'>) => {
  const body = await parseBody(request, MoveBody)
  const { name } = await ctx.params
  return Response.json(await setDatasetSource(getDb(), name, body.source, account))
})
