import { endpoint } from '@/lib/api'
import { getDb } from '@/lib/db'
import { sourceFacets } from '@/lib/sources'

export const dynamic = 'force-dynamic'

export const GET = endpoint(async () => Response.json(await sourceFacets(getDb())))
