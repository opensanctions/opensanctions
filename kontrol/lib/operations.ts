import { z } from 'zod'
import type { Operation, Tag } from './core/openapi.ts'
import * as datasets from './datasets/openapi.ts'
import * as plan from './plan/openapi.ts'

/** Every API operation, area by area; `npm run check-openapi` keeps this in step with the route files. */
export const operations: Operation[] = [
  ...plan.operations,
  ...datasets.operations,
  {
    method: 'get',
    path: '/api/openapi',
    operationId: 'getOpenApi',
    tag: 'API',
    summary: 'Get this OpenAPI document',
    description: 'Returns this document, including the explanation of the model, workflows and rules.',
    responses: { 200: { description: 'The OpenAPI 3.1 document.', schema: z.object({}).loose() } },
  },
]

export const tags: Tag[] = [...plan.tags, ...datasets.tags, { name: 'API', description: 'This document.' }]
