import { endpoint, intParam } from '@/lib/api'
import { getDb } from '@/lib/db'
import { TerritoryBody, parseBody } from '@/lib/schemas'
import { addTerritory, listTerritories } from '@/lib/territories'

export const dynamic = 'force-dynamic'

export const POST = endpoint(async (user, request, ctx: RouteContext<'/api/sources/[id]/territories'>) => {
  const body = await parseBody(request, TerritoryBody)
  const id = intParam((await ctx.params).id, 'Source')
  const db = getDb()
  return Response.json(await listTerritories(db, await addTerritory(db, id, body.code, user)))
})
