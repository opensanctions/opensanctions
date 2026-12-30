import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { removeSourceTerritory } from '@/lib/plan/territories'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const DELETE = endpoint(ops.removeSourceTerritory, async (account, _request, ctx: RouteContext<'/api/plan/sources/[id]/territories/[code]'>) => {
  const params = await ctx.params
  await removeSourceTerritory(getDb(), intParam(params.id, 'Source'), params.code, account)
  return new Response(null, { status: 204 })
})
