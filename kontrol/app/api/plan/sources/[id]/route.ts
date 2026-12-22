import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { renameSource } from '@/lib/plan/links'
import { NameBody } from '@/lib/plan/schemas'
import { parseBody } from '@/lib/core/schemas'
import { getSourceView } from '@/lib/plan/sources'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.getSource, async (_account, _request, ctx: RouteContext<'/api/plan/sources/[id]'>) => {
  return Response.json(await getSourceView(getDb(), intParam((await ctx.params).id, 'Source')))
})

export const PATCH = endpoint(ops.renameSource, async (account, request, ctx: RouteContext<'/api/plan/sources/[id]'>) => {
  const body = await parseBody(request, NameBody)
  const id = intParam((await ctx.params).id, 'Source')
  return Response.json(await renameSource(getDb(), id, body.name, account))
})
