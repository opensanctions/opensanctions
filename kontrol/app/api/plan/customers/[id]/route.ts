import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { ops } from '@/lib/plan/openapi'
import { getCustomer } from '@/lib/plan/signals'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.getCustomer, async (_account, _request, ctx: RouteContext<'/api/plan/customers/[id]'>) => {
  return Response.json(await getCustomer(getDb(), (await ctx.params).id))
})
