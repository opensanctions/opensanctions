import { createJob, listAccounts } from '@/lib/core/accounts'
import { endpoint } from '@/lib/core/api'
import { getDb } from '@/lib/core/db'
import { NewJobBody, parseBody } from '@/lib/core/schemas'
import { ops } from '@/lib/core/operations'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.listAccounts, async () => Response.json(await listAccounts(getDb())))

export const POST = endpoint(ops.createJob, async (_account, request) => {
  const body = await parseBody(request, NewJobBody)
  return Response.json(await createJob(getDb(), body), { status: 201 })
})
