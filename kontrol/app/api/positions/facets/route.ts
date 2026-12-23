import { endpoint } from '@/lib/core/api'
import { getZavodDb } from '@/lib/core/zavod'
import { positionFacets } from '@/lib/positions/read'
import { ops } from '@/lib/positions/openapi'

export const dynamic = 'force-dynamic'

export const GET = endpoint(ops.getPositionFacets, async () => Response.json(await positionFacets(await getZavodDb('position'))))
