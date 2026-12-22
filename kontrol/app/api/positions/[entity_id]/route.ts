import { endpoint } from '@/lib/core/api'
import { parseBody } from '@/lib/core/schemas'
import { getZavodDb } from '@/lib/core/zavod'
import { getPosition } from '@/lib/positions/read'
import { PositionChanges } from '@/lib/positions/schemas'
import { updatePosition } from '@/lib/positions/write'

export const dynamic = 'force-dynamic'

export const GET = endpoint('position:read', async (_account, _request, ctx: RouteContext<'/api/positions/[entity_id]'>) => {
  return Response.json(await getPosition(await getZavodDb(), (await ctx.params).entity_id))
})

export const PATCH = endpoint('position:write', async (account, request, ctx: RouteContext<'/api/positions/[entity_id]'>) => {
  const body = await parseBody(request, PositionChanges)
  return Response.json(await updatePosition(await getZavodDb(), (await ctx.params).entity_id, body, account))
})
