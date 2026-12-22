import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { mergeSources } from '@/lib/plan/merge'
import { MergeBody } from '@/lib/plan/schemas'
import { parseBody } from '@/lib/core/schemas'

export const dynamic = 'force-dynamic'

export const POST = endpoint('plan:write', async (account, request, ctx: RouteContext<'/api/plan/sources/[id]/merge'>) => {
  const id = intParam((await ctx.params).id, 'Source')
  const body = await parseBody(request, MergeBody)
  return Response.json(await mergeSources(getDb(), id, body.sources, account))
})
