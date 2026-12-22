import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { confirmSource } from '@/lib/plan/merge'

export const dynamic = 'force-dynamic'

export const POST = endpoint('plan:write', async (account, _request, ctx: RouteContext<'/api/plan/sources/[id]/confirm'>) => {
  const id = intParam((await ctx.params).id, 'Source')
  return Response.json(await confirmSource(getDb(), id, account))
})
