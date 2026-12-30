import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { createSource } from '@/lib/plan/links'
import { NameBody, SourceListQuery } from '@/lib/plan/schemas'
import { parseBody, parseQuery } from '@/lib/core/schemas'
import { listSources } from '@/lib/plan/sources'
import { ops } from '@/lib/plan/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.listSources, async (_account, request) => {
  const query = parseQuery(request.nextUrl.searchParams, SourceListQuery)
  const { rows, total } = await listSources(getDb(), query)
  return Response.json({ total, limit: query.limit, offset: query.offset, sources: rows })
})

export const POST = endpoint(ops.createSource, async (account, request) => {
  const body = await parseBody(request, NameBody)
  return Response.json(await createSource(getDb(), body.name, account), { status: 201 })
})
