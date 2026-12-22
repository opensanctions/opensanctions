import type { Operation, Tag } from './core/openapi.ts'
import * as core from './core/operations.ts'
import * as datasets from './datasets/openapi.ts'
import * as plan from './plan/openapi.ts'

/** Every API operation, area by area; `npm run check-openapi` keeps this in step with the route files. */
export const operations: Operation[] = [...plan.operations, ...datasets.operations, ...core.operations]

export const tags: Tag[] = [...plan.tags, ...datasets.tags, ...core.tags]
