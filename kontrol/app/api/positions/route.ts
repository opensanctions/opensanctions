import { endpoint } from '@/lib/core/api'
import { parseQuery } from '@/lib/core/schemas'
import { getZavodDb } from '@/lib/core/zavod'
import { listPositions } from '@/lib/positions/read'
import { PositionListQuery } from '@/lib/positions/schemas'
import { ops } from '@/lib/positions/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.listPositions, async (_account, request) => {
  const query = parseQuery(request.nextUrl.searchParams, PositionListQuery)
  const page = await listPositions(await getZavodDb('position'), query)
  return Response.json({ total: page.total, limit: query.limit, offset: query.offset, positions: page.positions })
})
