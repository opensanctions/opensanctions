import { endpoint, intParam } from '@/lib/api'
import { getDb } from '@/lib/db'
import { SignalChangesBody, parseBody } from '@/lib/schemas'
import { deleteSignal, updateSignal } from '@/lib/signals'

export const dynamic = 'force-dynamic'

export const PATCH = endpoint(async (user, request, ctx: RouteContext<'/api/signals/[id]'>) => {
  const body = await parseBody(request, SignalChangesBody)
  const id = intParam((await ctx.params).id, 'Signal')
  return Response.json(await updateSignal(getDb(), id, body, user))
})

export const DELETE = endpoint(async (user, _request, ctx: RouteContext<'/api/signals/[id]'>) => {
  await deleteSignal(getDb(), intParam((await ctx.params).id, 'Signal'), user)
  return new Response(null, { status: 204 })
})
