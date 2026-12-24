import { expect, test } from 'vitest'
import { db, makeDataset } from '../../test/fixtures.ts'
import { NotFoundError } from '../core/errors.ts'
import { getDataset } from './read.ts'

test('a dataset is read by name as the catalog describes it', async () => {
  await makeDataset('us_list', { title: 'US List', publisher_country: 'us', deprecated: true })

  expect(await getDataset(db(), 'us_list')).toEqual({
    name: 'us_list',
    title: 'US List',
    publisher_name: null,
    publisher_country: 'us',
    url: null,
    deprecated: true,
    published_on: null,
  })
  await expect(getDataset(db(), 'unknown')).rejects.toThrow(NotFoundError)
})
