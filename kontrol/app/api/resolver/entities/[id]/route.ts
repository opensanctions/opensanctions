import { endpoint } from '@/lib/core/api'
import { getZavodDb } from '@/lib/core/zavod'
import { ops } from '@/lib/resolver/openapi'
import { getEntity } from '@/lib/resolver/read'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.getEntity, async (_account, _request, ctx: RouteContext<'/api/resolver/entities/[id]'>) => {
  return Response.json(await getEntity(await getZavodDb('resolver', 'statement'), (await ctx.params).id))
})
