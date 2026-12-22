import { endpoint } from '@/lib/core/api'
import { buildOpenApi } from '@/lib/core/openapi'
import { operations, tags } from '@/lib/operations'
import { ops } from '@/lib/core/operations'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.getOpenApi, async () => Response.json(buildOpenApi(operations, tags)))
