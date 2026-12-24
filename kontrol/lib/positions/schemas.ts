import { z } from 'zod'
import { Offset, Timestamp, body } from '../core/schemas.ts'
import { TOPIC_CODES } from './topics.ts'

const DEFAULT_LIMIT = 50
export const MAX_LIMIT = 1000

export const POSITION_SORTS = ['created', '-created', 'modified', '-modified', 'random'] as const

/** The value of the topic filter that asks for positions without any topic. */
export const NO_TOPIC = 'none'

export const Position = z
  .object({
    entity_id: z.string().describe('Id of the position entity; a Wikidata QID for positions from Wikidata.'),
    caption: z.string(),
    countries: z.array(z.string()).describe('Country codes.'),
    subnational_areas: z.array(z.string()),
    is_pep: z.boolean().nullable().describe('Whether holders are politically exposed; null while undecided.'),
    topics: z
      .array(z.string())
      .describe('Every topic of the position: its scope and roles, and any other topic its crawler gave it.'),
    dataset: z.string().describe('The dataset that first reported the position.'),
    created_at: Timestamp.describe('When a crawler first saw the position.'),
    last_seen: Timestamp.nullable().describe('When a crawler last asked for its categorisation.'),
    modified_at: Timestamp.nullable().describe('When someone last changed the categorisation; null if nobody has.'),
    modified_by: z.string().nullable().describe('Name of the account that made that change.'),
  })
  .meta({ id: 'Position', description: 'A position and how it is categorised.' })
export type Position = z.infer<typeof Position>

const PepFilter = z
  .enum(['true', 'false', 'null'], { error: 'Parameter is_pep must be true, false or null' })
  .optional()
  .describe('true: PEP; false: not a PEP; null: undecided.')

export const PositionListQuery = z.object({
  q: z.string().trim().optional().describe('Part of the caption, or one exact entity id.'),
  dataset: z.string().optional(),
  country: z.string().toLowerCase().optional().describe('A country code the position must hold, in any case.'),
  is_pep: PepFilter,
  topic: z
    .string()
    .optional()
    .describe(`A topic the position must have, e.g. gov.national; ${NO_TOPIC} for positions without any topic.`),
  sort: z
    .enum(POSITION_SORTS, { error: `Parameter sort must be one of ${POSITION_SORTS.join(', ')}` })
    .default('-created')
    .describe(
      'created, -created: by when a crawler first saw the position, oldest or newest first. modified, ' +
        '-modified: by when the categorisation last changed, oldest or newest first, positions nobody changed ' +
        'last. random: a new random draw of the matching positions on every request, to sample them; offset then ' +
        'selects nothing in particular.',
    ),
  limit: z.coerce
    .number({ error: 'Parameter limit must be a positive integer' })
    .int({ error: 'Parameter limit must be a positive integer' })
    .min(1, 'Parameter limit must be a positive integer')
    .max(MAX_LIMIT, `Parameter limit must be at most ${MAX_LIMIT}`)
    .default(DEFAULT_LIMIT)
    .meta({ type: 'integer', minimum: 1, maximum: MAX_LIMIT }),
  offset: Offset,
})
export type PositionListQuery = z.infer<typeof PositionListQuery>

export const PositionPage = z
  .object({ total: z.int(), limit: z.int(), offset: z.int(), positions: z.array(Position) })
  .meta({ id: 'PositionPage' })

const Count = z.object({ value: z.string(), count: z.int() })
export const PositionFacets = z
  .object({
    datasets: z.array(Count),
    countries: z.array(Count),
    topics: z
      .array(Count)
      .describe(`Per topic any position has; the value ${NO_TOPIC} counts the positions without any topic.`),
    is_pep: z.object({ true: z.int(), false: z.int(), null: z.int() }),
  })
  .meta({ id: 'PositionFacets', description: 'How many positions each filter value would leave.' })
export type PositionFacets = z.infer<typeof PositionFacets>

export const PositionChanges = body({
  is_pep: z
    .boolean({ error: 'Field is_pep must be true, false or null' })
    .nullable()
    .optional()
    .describe('true or false to decide; null to make it undecided again.'),
  topics: z
    .array(z.string({ error: 'Field topics must be a list of topics' }), { error: 'Field topics must be a list of topics' })
    .optional()
    .describe(
      `The position's topics from now on: ${TOPIC_CODES.join(', ')}. Other topics the position already has may ` +
        'be listed too, and are kept either way.',
    ),
})
export type PositionChanges = z.infer<typeof PositionChanges>
