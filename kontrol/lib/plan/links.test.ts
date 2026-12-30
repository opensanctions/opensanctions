import { expect, test } from 'vitest'
import { db, makeDataset, makeAccount } from '../../test/fixtures.ts'
import { NotFoundError } from '../core/errors.ts'
import { createSource, getDatasetSource } from './links.ts'

test("a dataset's source is found by the dataset's name once it is linked", async () => {
  const source = await createSource(db(), 'A source', await makeAccount())
  await makeDataset('linked', { source_id: source.id })
  await makeDataset('unlinked')

  expect(await getDatasetSource(db(), 'linked')).toMatchObject({ id: source.id, datasets: ['linked'] })
  await expect(getDatasetSource(db(), 'unlinked')).rejects.toThrow(NotFoundError)
  await expect(getDatasetSource(db(), 'unknown')).rejects.toThrow(NotFoundError)
})
