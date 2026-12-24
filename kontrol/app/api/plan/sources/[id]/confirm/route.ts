import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { confirmSource } from '@/lib/plan/merge'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const POST = endpoint(ops.confirmSource, async (account, _request, ctx: RouteContext<'/api/plan/sources/[id]/confirm'>) => {
  const id = intParam((await ctx.params).id, 'Source')
  return Response.json(await confirmSource(getDb(), id, account))
})
