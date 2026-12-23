import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { addSourceAlias, removeSourceAlias } from '@/lib/plan/links'
import { AliasBody, AliasQuery } from '@/lib/plan/schemas'
import { parseBody, parseQuery } from '@/lib/core/schemas'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const POST = endpoint(ops.addSourceAlias, async (account, request, ctx: RouteContext<'/api/plan/sources/[id]/aliases'>) => {
  const id = intParam((await ctx.params).id, 'Source')
  const body = await parseBody(request, AliasBody)
  return Response.json(await addSourceAlias(getDb(), id, body.alias, account))
})

export const DELETE = endpoint(ops.removeSourceAlias, async (account, request, ctx: RouteContext<'/api/plan/sources/[id]/aliases'>) => {
  const id = intParam((await ctx.params).id, 'Source')
  const query = parseQuery(request.nextUrl.searchParams, AliasQuery)
  return Response.json(await removeSourceAlias(getDb(), id, query.alias, account))
})
