import { endpoint } from '@/lib/core/api'
import { parseQuery } from '@/lib/core/schemas'
import { getZavodDb } from '@/lib/core/zavod'
import { ops } from '@/lib/resolver/openapi'
import { listEntityStatements } from '@/lib/resolver/read'
import { StatementQuery } from '@/lib/resolver/schemas'

export const dynamic = 'force-dynamic'

type Ctx = RouteContext<'/api/resolver/entities/[id]/statements'>

export const GET = endpoint(ops.listEntityStatements, async (_account, request, ctx: Ctx) => {
  const query = parseQuery(request.nextUrl.searchParams, StatementQuery)
  const zavod = await getZavodDb('resolver', 'statement')
  return Response.json({ statements: await listEntityStatements(zavod, (await ctx.params).id, query) })
})
