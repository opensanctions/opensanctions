import { endpoint } from '@/lib/api'
import { buildOpenApi } from '@/lib/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async () => Response.json(buildOpenApi()))
