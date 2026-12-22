import { endpoint, intParam } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { SignalChangesBody } from '@/lib/plan/schemas'
import { parseBody } from '@/lib/core/schemas'
import { deleteSignal, updateSignal } from '@/lib/plan/signals'

export const dynamic = 'force-dynamic'

export const PATCH = endpoint(async (user, request, ctx: RouteContext<'/api/plan/signals/[id]'>) => {
  const body = await parseBody(request, SignalChangesBody)
  const id = intParam((await ctx.params).id, 'Signal')
  return Response.json(await updateSignal(getDb(), id, body, user))
})

export const DELETE = endpoint(async (user, _request, ctx: RouteContext<'/api/plan/signals/[id]'>) => {
  await deleteSignal(getDb(), intParam((await ctx.params).id, 'Signal'), user)
  return new Response(null, { status: 204 })
})
