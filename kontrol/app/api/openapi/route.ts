import { endpoint } from '@/lib/core/api'
import { buildOpenApi } from '@/lib/core/openapi'
import { operations, tags } from '@/lib/operations'

export const dynamic = 'force-dynamic'

export const GET = endpoint('any', async () => Response.json(buildOpenApi(operations, tags)))
