import { expect, test } from 'vitest'
import { db, makeDataset, makeAccount, stubTerritories } from '../../test/fixtures.ts'
import { ConflictError } from '../core/errors.ts'
import { createSource } from './links.ts'
import { addTerritory, listTerritories, removeTerritory } from './territories.ts'

test("a territory can be unlinked unless it is the publisher country of one of the source's datasets", async () => {
  const account = await makeAccount()
  stubTerritories()
  const source = await createSource(db(), 'A source', account)
  await makeDataset('de_list', { source_id: source.id, publisher_country: 'DE' })
  await addTerritory(db(), source.id, 'de', account)
  await addTerritory(db(), source.id, 'fr', account)

  await removeTerritory(db(), source.id, 'fr', account)
  await expect(removeTerritory(db(), source.id, 'de', account)).rejects.toThrow(ConflictError)

  expect((await listTerritories(db(), source.id)).map((t) => t.code)).toEqual(['de'])
})
