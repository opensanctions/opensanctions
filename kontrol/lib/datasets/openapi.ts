import { z } from 'zod'
import type { Tag } from '../core/openapi.ts'
import { defineOperations, notFound } from '../core/openapi.ts'
import { Dataset } from './schemas.ts'

export const tags: Tag[] = [{ name: 'Datasets', description: 'What the catalogs say about each published dataset.' }]

export const ops = defineOperations({
  getDataset: {
    method: 'get',
    path: '/api/datasets/{name}',
    permission: 'dataset:read',
    tag: 'Datasets',
    summary: 'Get a dataset',
    description:
      "The catalog's facts about a dataset: title, publisher, upstream URL and whether it is deprecated. The " +
      'source it is planned under is at `/api/plan/datasets/{name}/source`.',
    params: z.object({ name: z.string().describe('Catalog dataset name, e.g. us_ofac_sdn.') }),
    responses: { 200: { description: 'The dataset.', schema: Dataset }, 404: notFound('Dataset') },
  },
})

export const operations = Object.values(ops)
