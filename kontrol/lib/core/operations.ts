import { z } from 'zod'
import type { Operation, Tag } from './openapi.ts'
import { Me, NewSecret } from './schemas.ts'

export const tags: Tag[] = [{ name: 'API', description: 'The calling account, and this document.' }]

/** The operations that belong to no area. */
export const operations: Operation[] = [
  {
    method: 'get',
    path: '/api/me',
    operationId: 'getMe',
    tag: 'API',
    summary: 'Get the calling account',
    description: 'Who the secret belongs to and which roles it holds. Use it to check a secret works.',
    responses: { 200: { description: 'The account.', schema: Me } },
  },
  {
    method: 'post',
    path: '/api/me/rotate',
    operationId: 'rotateMySecret',
    tag: 'API',
    summary: 'Replace the calling account’s secret',
    description:
      'Returns a new secret, shown only in this response. The secret used for this request stops working at once.',
    responses: { 200: { description: 'The new secret.', schema: NewSecret } },
  },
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
