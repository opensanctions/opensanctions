import { z } from 'zod'
import type { Tag } from '../core/openapi.ts'
import { defineOperations, invalid } from '../core/openapi.ts'
import { ErrorBody } from '../core/schemas.ts'
import { DecisionListQuery, DecisionPage, Entity, StatementList, StatementQuery } from './schemas.ts'

export const tags: Tag[] = [
  {
    name: 'Resolver',
    description:
      'Which records are one entity: the decisions that join IDs or keep them apart, the entity any ID belongs ' +
      'to now, and what each of its records says. Read-only.',
  },
]

const Params = z.object({
  id: z.string().describe('Any ID: a canonical ID such as Q7747 or NK-…, or the ID of one source record.'),
})
const zavodDown = { description: "zavod's database is unavailable or has changed shape.", schema: ErrorBody }
const unknown = { description: 'No decision and no statement mentions the ID.', schema: ErrorBody }

/** The resolver operations. */
export const ops = defineOperations({
  listDecisions: {
    method: 'get',
    path: '/api/resolver/decisions',
    permission: 'resolver:read',
    tag: 'Resolver',
    summary: 'List decisions',
    description:
      'Rows of the resolver as stored. Without parameters: the live positive, negative and unsure rows, newest ' +
      'first. A changed decision is a deleted row and a new one made at the same moment, so `state=all` with ' +
      '`id` gives the history of one ID.',
    query: DecisionListQuery,
    responses: { 200: { description: 'A page of decisions.', schema: DecisionPage }, 400: invalid, 503: zavodDown },
  },
  getEntity: {
    method: 'get',
    path: '/api/resolver/entities/{id}',
    permission: 'resolver:read',
    tag: 'Resolver',
    summary: 'Get the entity an ID belongs to',
    description:
      'The IDs joined to this one by live positive decisions, and every decision that touches one of them. Any ' +
      'member gives the same entity; `canonical_id` says which ID stands for it. An ID joined to nothing is an ' +
      'entity of one.',
    params: Params,
    responses: { 200: { description: 'The entity.', schema: Entity }, 404: unknown, 503: zavodDown },
  },
  listEntityStatements: {
    method: 'get',
    path: '/api/resolver/entities/{id}/statements',
    permission: 'resolver:read',
    tag: 'Resolver',
    summary: "List an entity's statements",
    description:
      'What every record of the entity says, record by record in the order of its members, then by property. ' +
      'All of them at once: an entity has at most a few thousand.',
    params: Params,
    query: StatementQuery,
    responses: { 200: { description: 'The statements.', schema: StatementList }, 400: invalid, 404: unknown, 503: zavodDown },
  },
})

export const operations = Object.values(ops)
