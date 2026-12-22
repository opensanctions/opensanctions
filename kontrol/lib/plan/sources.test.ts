import { expect, test } from 'vitest'
import { db, makeUser } from '../../test/fixtures.ts'
import { createSource } from './links.ts'
import { mergeSources } from './merge.ts'
import { lookupSources, similarSources } from './sources.ts'

test('lookup and similar sources match on search text and never return tombstones', async () => {
  const user = await makeUser()
  const bank = await createSource(db(), 'Central Bank of Narnia sanctions', user)
  const debarred = await createSource(db(), 'Narnia central bank debarment', user)
  await createSource(db(), 'Fruit importers register', user)
  const gone = await createSource(db(), 'Narnia central bank warnings', user)
  await mergeSources(db(), debarred.id, [gone.id], user)

  const found = await lookupSources(db(), 'narnia central bank', 10)
  const similar = await similarSources(db(), bank.id, 10)

  expect(found.map((s) => s.id).sort()).toEqual([bank.id, debarred.id])
  expect(similar?.map((s) => s.id)).toEqual([debarred.id])
})
