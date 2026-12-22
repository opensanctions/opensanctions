import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { removeTerritory } from '@/lib/plan/territories'

export const dynamic = 'force-dynamic'

export const DELETE = endpoint(async (user, _request, ctx: RouteContext<'/api/plan/sources/[id]/territories/[code]'>) => {
  const params = await ctx.params
  await removeTerritory(getDb(), intParam(params.id, 'Source'), params.code.trim().toLowerCase(), user)
  return new Response(null, { status: 204 })
})
