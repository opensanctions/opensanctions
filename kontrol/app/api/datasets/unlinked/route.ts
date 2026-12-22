import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { UnlinkedQuery, parseQuery } from '@/lib/schemas'
import { listUnlinkedDatasets } from '@/lib/sources'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async (_user, request) => {
  const query = parseQuery(request.nextUrl.searchParams, UnlinkedQuery)
  const { rows, total } = await listUnlinkedDatasets(getDb(), query)
  return Response.json({ total, limit: query.limit, offset: query.offset, datasets: rows })
})
