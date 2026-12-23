import { expect, test } from 'vitest'
import { db, makeAccount } from '../../test/fixtures.ts'
import { createSource } from './links.ts'
import { mergeSources } from './merge.ts'
import { lookupSources, listSimilarSources } from './sources.ts'

test('lookup and similar sources match on search text', async () => {
  const account = await makeAccount()
  const bank = await createSource(db(), 'Central Bank of Narnia sanctions', account)
  const debarred = await createSource(db(), 'Narnia central bank debarment', account)
  await createSource(db(), 'Fruit importers register', account)
  const gone = await createSource(db(), 'Narnia central bank warnings', account)
  await mergeSources(db(), debarred.id, [gone.id], account)

  const found = await lookupSources(db(), 'narnia central bank', 10)
  const similar = await listSimilarSources(db(), bank.id, 10)

  // a tombstone is never returned
  expect(found.map((s) => s.id).sort()).toEqual([bank.id, debarred.id])
  expect(similar.map((s) => s.id)).toEqual([debarred.id])
})
