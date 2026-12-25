import { z } from 'zod'
import type { Tag } from '../core/openapi.ts'
import { defineOperations, invalid, notFound } from '../core/openapi.ts'
import { ErrorBody } from '../core/schemas.ts'
import { Position, PositionChanges, PositionFacets, PositionListQuery, PositionPage } from './schemas.ts'

export const tags: Tag[] = [
  {
    name: 'Positions',
    description:
      'The positions crawlers have found, and how each is categorised: whether its holders are politically ' +
      'exposed, its scope and its roles. Crawlers read the categorisation on their next run.',
  },
]

const Params = z.object({ entity_id: z.string().describe('Id of the position entity, e.g. Q11696.') })
const zavodDown = { description: "zavod's database is unavailable or has changed shape.", schema: ErrorBody }

/** The positions operations. */
export const ops = defineOperations({
  listPositions: {
    method: 'get',
    path: '/api/positions',
    permission: 'position:read',
    tag: 'Positions',
    summary: 'List positions',
    description: 'Positions as they are categorised now, the most recently found first.',
    query: PositionListQuery,
    responses: { 200: { description: 'A page of positions.', schema: PositionPage }, 400: invalid, 503: zavodDown },
  },
  getPositionFacets: {
    method: 'get',
    path: '/api/positions/facets',
    permission: 'position:read',
    tag: 'Positions',
    summary: 'Count positions by filter value',
    description:
      'How many positions there are per dataset, per country, per topic and per PEP decision. The counts may be up ' +
      'to five minutes old.',
    responses: { 200: { description: 'The counts.', schema: PositionFacets }, 503: zavodDown },
  },
  getPosition: {
    method: 'get',
    path: '/api/positions/{entity_id}',
    permission: 'position:read',
    tag: 'Positions',
    summary: 'Get a position',
    description: 'One position as it is categorised now.',
    params: Params,
    responses: { 200: { description: 'The position.', schema: Position }, 404: notFound('Position'), 503: zavodDown },
  },
  updatePosition: {
    method: 'patch',
    path: '/api/positions/{entity_id}',
    permission: 'position:write',
    tag: 'Positions',
    summary: 'Change how a position is categorised',
    description:
      'Decide whether it is a PEP, and say which topics it has. A field the body leaves out stays as it is; ' +
      '`topics` replaces the whole list, so send every topic the position should have, or an empty list for ' +
      'none. A position has one scope at most (gov.national, gov.state, gov.muni, gov.igo), and naming two is ' +
      'refused. Topics its crawler gave it that cannot be set here are kept whether the list names them or not, ' +
      'so the `topics` of a position as read can always be sent back.',
    params: Params,
    body: PositionChanges,
    responses: {
      200: { description: 'The position after the change.', schema: Position },
      400: invalid,
      404: notFound('Position'),
      503: zavodDown,
    },
  },
})

export const operations = Object.values(ops)
