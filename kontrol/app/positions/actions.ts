'use server'

import { z } from 'zod'

import { ask } from '@/lib/core/api'
import { parse } from '@/lib/core/schemas'
import { getZavodDb } from '@/lib/core/zavod'
import { ops } from '@/lib/positions/openapi'
import { PositionChanges } from '@/lib/positions/schemas'
import type { Position } from '@/lib/positions/schemas'
import { updatePosition } from '@/lib/positions/write'

const EntityId = z.string({ error: 'Unknown position' }).min(1, 'Unknown position')

/**
 * Change a position's categorisation as the signed-in account and hand back the position as saved.
 *
 * It does not refresh the page: the table keeps the rows it shows, changed or not, until it is reloaded.
 */
export async function updatePositionAction(
  entityId: string,
  changes: z.input<typeof PositionChanges>,
): Promise<{ position?: Position; error?: string }> {
  const { result, error } = await ask(ops.updatePosition, async (account) =>
    updatePosition(await getZavodDb('position'), parse(EntityId, entityId), parse(PositionChanges, changes), account),
  )
  return { position: result, error }
}
