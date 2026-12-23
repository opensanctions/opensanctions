import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { TerritoryBody } from '@/lib/plan/schemas'
import { parseBody } from '@/lib/core/schemas'
import { addSourceTerritory, listTerritories } from '@/lib/plan/territories'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const POST = endpoint(ops.addSourceTerritory, async (account, request, ctx: RouteContext<'/api/plan/sources/[id]/territories'>) => {
  const body = await parseBody(request, TerritoryBody)
  const id = intParam((await ctx.params).id, 'Source')
  const db = getDb()
  return Response.json(await listTerritories(db, await addSourceTerritory(db, id, body.code, account)))
})
