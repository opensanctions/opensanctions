import { endpoint } from '@/lib/core/api'
import { getZavodDb } from '@/lib/core/zavod'
import { positionFacets } from '@/lib/positions/read'

export const dynamic = 'force-dynamic'

export const GET = endpoint('position:read', async () => Response.json(await positionFacets(await getZavodDb())))
