import { endpoint, intParam } from '@/lib/api'
import { getDb } from '@/lib/db'
import { addAlias, removeAlias } from '@/lib/links'
import { AliasBody, AliasQuery, parseBody, parseQuery } from '@/lib/schemas'

export const dynamic = 'force-dynamic'

export const POST = endpoint(async (user, request, ctx: RouteContext<'/api/sources/[id]/aliases'>) => {
  const id = intParam((await ctx.params).id, 'Source')
  const body = await parseBody(request, AliasBody)
  return Response.json(await addAlias(getDb(), id, body.alias, user))
})

export const DELETE = endpoint(async (user, request, ctx: RouteContext<'/api/sources/[id]/aliases'>) => {
  const id = intParam((await ctx.params).id, 'Source')
  const query = parseQuery(request.nextUrl.searchParams, AliasQuery)
  return Response.json(await removeAlias(getDb(), id, query.alias, user))
})
