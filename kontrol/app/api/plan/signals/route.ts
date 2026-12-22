import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { SignalBody, SignalListQuery } from '@/lib/plan/schemas'
import { parseBody, parseQuery } from '@/lib/core/schemas'
import { createSignal, listSignals } from '@/lib/plan/signals'

export const dynamic = 'force-dynamic'

export const GET = endpoint('plan:read', async (_user, request) => {
  const { limit, offset, ...filter } = parseQuery(request.nextUrl.searchParams, SignalListQuery)
  return Response.json(await listSignals(getDb(), filter, limit, offset))
})

export const POST = endpoint('plan:write', async (account, request) => {
  const body = await parseBody(request, SignalBody)
  return Response.json(await createSignal(getDb(), body, account), { status: 201 })
})
