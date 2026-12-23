import { z } from 'zod'
import { JUDGEMENTS } from '../core/nomenklatura.ts'
import { Offset, Timestamp } from '../core/schemas.ts'

const DEFAULT_LIMIT = 50
export const MAX_LIMIT = 10_000

export const DECISION_STATES = ['live', 'deleted', 'all'] as const
export const DECISION_SORTS = ['created', '-created', 'deleted', '-deleted'] as const

const ResolverTime = z.string().describe('An ISO 8601 time in UTC, as the resolver stores it.')

const decision = {
  id: z.int().describe("The row's own key; a changed decision is a new row."),
  target: z.string().describe('One ID of the pair: the larger by the resolver’s ordering. The pair has no direction.'),
  source: z.string().describe('The other ID of the pair.'),
  judgement: z.enum(JUDGEMENTS),
  user: z.string().describe('Who decided: a person or an automated job.'),
  created_at: ResolverTime,
  deleted_at: ResolverTime.nullable().describe('When the row was superseded or removed; null while it is live.'),
}

export const Decision = z
  .object({ ...decision, score: z.number().nullable().describe('A matcher’s score; only suggestions carry one.') })
  .meta({ id: 'ResolverDecision', description: 'One row of the resolver: a judgement on a pair of IDs.' })
export type Decision = z.infer<typeof Decision>

export const DecisionListQuery = z.object({
  id: z.string().optional().describe('Rows where either side of the pair is this ID.'),
  target: z.string().optional(),
  source: z.string().optional(),
  judgement: z
    .enum(JUDGEMENTS, { error: `Parameter judgement must be one of ${JUDGEMENTS.join(', ')}` })
    .optional()
    .describe('Without it, positive, negative and unsure rows; no_judgement rows are suggestions and come only when asked for.'),
  user: z.string().optional(),
  state: z
    .enum(DECISION_STATES, { error: `Parameter state must be one of ${DECISION_STATES.join(', ')}` })
    .default('live')
    .describe('live: rows in force. deleted: rows that were superseded or removed. all: both.'),
  sort: z
    .enum(DECISION_SORTS, { error: `Parameter sort must be one of ${DECISION_SORTS.join(', ')}` })
    .default('-created')
    .describe('By when the row was made or deleted, oldest or newest first; live rows come last in a deleted sort.'),
  limit: z.coerce
    .number({ error: 'Parameter limit must be a positive integer' })
    .int({ error: 'Parameter limit must be a positive integer' })
    .min(1, 'Parameter limit must be a positive integer')
    .max(MAX_LIMIT, `Parameter limit must be at most ${MAX_LIMIT}`)
    .default(DEFAULT_LIMIT)
    .meta({ type: 'integer', minimum: 1, maximum: MAX_LIMIT }),
  offset: Offset,
})
export type DecisionListQuery = z.infer<typeof DecisionListQuery>

export const DecisionPage = z
  .object({ limit: z.int(), offset: z.int(), decisions: z.array(Decision) })
  .meta({ id: 'ResolverDecisionPage', description: 'A page of decisions. There is no total: a page shorter than its limit is the last.' })

export const EntityDecision = z
  .object({
    ...decision,
    other_id: z.string().nullable().describe('The side of the pair that is not in this entity; null when both are.'),
    other_canonical_id: z.string().nullable().describe('The canonical ID of the entity `other_id` belongs to now.'),
  })
  .meta({ id: 'ResolverEntityDecision', description: 'A decision that touches a member of an entity.' })
export type EntityDecision = z.infer<typeof EntityDecision>

export const Member = z
  .object({
    id: z.string(),
    statements: z.int().describe('How many statements the record has; none for a generated ID or an unloaded record.'),
    schemata: z.array(z.string()),
    datasets: z.array(z.string()),
    first_seen: Timestamp.nullable(),
    last_seen: Timestamp.nullable(),
    loaded_as: z
      .array(z.string())
      .describe('The canonical IDs its statements were loaded with; any other than the entity’s own means they are stale.'),
  })
  .meta({ id: 'ResolverMember', description: 'One ID of an entity, and what its statements say of it as a record.' })
export type Member = z.infer<typeof Member>

export const Entity = z
  .object({
    id: z.string().describe('The ID that was asked for.'),
    canonical_id: z.string().describe('The ID that stands for the entity: the largest of its members.'),
    members: z.array(Member).describe('Every ID joined by live positive decisions, the largest first.'),
    decisions: z
      .array(EntityDecision)
      .describe('Every positive, negative and unsure row that touches a member, live and deleted, newest first.'),
  })
  .meta({ id: 'ResolverEntity', description: 'The entity an ID belongs to, as the resolver has it now.' })
export type Entity = z.infer<typeof Entity>

export const Statement = z
  .object({
    id: z.string(),
    entity_id: z.string().describe('The record the statement belongs to.'),
    canonical_id: z.string().describe('The canonical ID the statement was loaded with.'),
    prop: z.string(),
    prop_type: z.string(),
    schema: z.string(),
    value: z.string(),
    original_value: z.string().nullable().describe('The value as the source wrote it, when cleaning changed it.'),
    dataset: z.string().nullable(),
    origin: z.string().nullable(),
    lang: z.string().nullable(),
    external: z.boolean(),
    first_seen: Timestamp.nullable(),
    last_seen: Timestamp.nullable(),
  })
  .meta({ id: 'ResolverStatement', description: 'One value of one property of one source record.' })
export type Statement = z.infer<typeof Statement>

export const StatementQuery = z.object({
  dataset: z.string().optional().describe('Only statements of this dataset.'),
  prop: z.string().optional().describe('Only statements of this property, e.g. birthDate.'),
})
export type StatementQuery = z.infer<typeof StatementQuery>

export const ENTITY_TABS = ['cluster', 'not', 'history'] as const
const SHOWN = ['positive', 'negative', 'unsure'] as const
export const HISTORY_STATES = ['live', 'deleted'] as const

/** The view of an entity's page: its tab, that tab's filters, and the ID the reader came by. */
export const EntityView = z.object({
  tab: z.enum(ENTITY_TABS, { error: `Parameter tab must be one of ${ENTITY_TABS.join(', ')}` }).default('cluster'),
  dataset: z.string().optional(),
  prop: z.string().optional(),
  user: z.string().optional(),
  judgement: z.enum(SHOWN, { error: `Parameter judgement must be one of ${SHOWN.join(', ')}` }).optional(),
  state: z.enum(HISTORY_STATES, { error: `Parameter state must be one of ${HISTORY_STATES.join(', ')}` }).optional(),
  from: z.string().optional(),
})
export type EntityView = z.infer<typeof EntityView>

/** The view of the resolver's entry page: the ID its box was sent with. */
export const EntryView = z.object({ id: z.string().trim().optional() })

export const StatementList = z.object({ statements: z.array(Statement) }).meta({ id: 'ResolverStatementList' })
