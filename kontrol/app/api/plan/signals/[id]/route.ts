import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { SignalChangesBody } from '@/lib/plan/schemas'
import { parseBody } from '@/lib/core/schemas'
import { deleteSignal, updateSignal } from '@/lib/plan/signals'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const PATCH = endpoint(ops.updateSignal, async (account, request, ctx: RouteContext<'/api/plan/signals/[id]'>) => {
  const body = await parseBody(request, SignalChangesBody)
  const id = intParam((await ctx.params).id, 'Signal')
  return Response.json(await updateSignal(getDb(), id, body, account))
})

export const DELETE = endpoint(ops.deleteSignal, async (account, _request, ctx: RouteContext<'/api/plan/signals/[id]'>) => {
  await deleteSignal(getDb(), intParam((await ctx.params).id, 'Signal'), account)
  return new Response(null, { status: 204 })
})
