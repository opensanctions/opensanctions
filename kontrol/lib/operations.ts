import { buildOpenApi } from './core/openapi.ts'
import type { Operation, Tag } from './core/openapi.ts'
import * as core from './core/operations.ts'
import * as datasets from './datasets/openapi.ts'
import * as plan from './plan/openapi.ts'
import * as positions from './positions/openapi.ts'
import * as resolver from './resolver/openapi.ts'
import * as reviews from './reviews/openapi.ts'

/** Every API operation, area by area; `npm run check-openapi` keeps this in step with the route files. */
export const operations: Operation[] = [
  ...plan.operations,
  ...positions.operations,
  ...reviews.operations,
  ...resolver.operations,
  ...datasets.operations,
  ...core.operations,
]

export const tags: Tag[] = [...plan.tags, ...positions.tags, ...reviews.tags, ...resolver.tags, ...datasets.tags, ...core.tags]

/** Build the OpenAPI document of the whole API. */
export function getOpenApi(): Record<string, unknown> {
  return buildOpenApi(operations, tags)
}
