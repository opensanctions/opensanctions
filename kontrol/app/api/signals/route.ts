import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { SignalBody, SignalListQuery, parseBody, parseQuery } from '@/lib/schemas'
import { createSignal, listSignals } from '@/lib/signals'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async (_user, request) => {
  const { limit, offset, ...filter } = parseQuery(request.nextUrl.searchParams, SignalListQuery)
  return Response.json(await listSignals(getDb(), filter, limit, offset))
})

export const POST = endpoint(async (user, request) => {
  const body = await parseBody(request, SignalBody)
  return Response.json(await createSignal(getDb(), body, user), { status: 201 })
})
