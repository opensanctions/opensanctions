import { z } from 'zod'
import { EVENT_KINDS } from './db.ts'
import { ApiError } from './errors.ts'
import { SOURCE_SORTS } from './sourcesHref.ts'

const DEFAULT_LIMIT = 10
const MAX_LIMIT = 50

// `Response.json` serialises dates as ISO 8601 strings, which JSON Schema can't express for z.date() without this meta.
const Timestamp = z.date().meta({ type: 'string', format: 'date-time' })

const Published = z.iso
  .date()
  .nullable()
  .describe("Date the source's first dataset was published (the catalog's coverage start); null if it has none.")

const Stub = z
  .boolean()
  .describe('True for a stub: a source the sync created for a catalog dataset that nobody has merged or confirmed yet.')

const Sort = z.enum(SOURCE_SORTS, { error: `Parameter sort must be one of ${SOURCE_SORTS.join(', ')}` })

/** Parse a `limit` query parameter, falling back to the default and capping at the maximum. */
function parseLimit(value: string | null | undefined): number {
  const limit = Number.parseInt(value ?? '', 10)
  if (!Number.isFinite(limit) || limit < 1) return DEFAULT_LIMIT
  return Math.min(limit, MAX_LIMIT)
}

const Limit = z
  .string()
  .optional()
  .transform(parseLimit)
  .meta({
    type: 'integer',
    minimum: 1,
    maximum: MAX_LIMIT,
    description:
      `Maximum number of results. Invalid values fall back to ${DEFAULT_LIMIT}; ` +
      `larger values are capped at ${MAX_LIMIT}.`,
  })

const SourceRef = z.int({ error: 'Field source must be a source id' })

function body<T extends z.ZodRawShape>(shape: T) {
  return z.object(shape, { error: 'Body must be a JSON object' })
}

function requiredText(field: string) {
  return z.string({ error: `Field ${field} is required` }).trim().min(1, `Field ${field} is required`)
}

export const LookupQuery = z.object({
  q: z
    .string({ error: 'Parameter q is required' })
    .trim()
    .min(1, 'Parameter q is required')
    .describe('Free text: a name, acronym, hostname or the customer\'s own wording.'),
  limit: Limit,
})

export const LimitQuery = z.object({ limit: Limit })

const Offset = z.coerce
  .number({ error: 'Parameter offset must be a non-negative integer' })
  .int({ error: 'Parameter offset must be a non-negative integer' })
  .min(0, 'Parameter offset must be a non-negative integer')
  .default(0)
  .meta({ type: 'integer', minimum: 0, description: 'Number of results to skip, for paging.' })

export const NameBody = body({ name: requiredText('name').describe('Source name; surrounding whitespace is trimmed.') })

export const AliasBody = body({
  alias: requiredText('alias').describe(
    'A name for the source seen outside OpenSanctions data, e.g. on a customer list.',
  ),
})

export const AliasQuery = z.object({
  alias: z
    .string({ error: 'Parameter alias is required' })
    .trim()
    .min(1, 'Parameter alias is required')
    .describe('The alias to remove, exactly as the source lists it.'),
})

export const TerritoryBody = body({
  code: requiredText('code')
    .toLowerCase()
    .describe('Territory code, as in https://data.opensanctions.org/meta/territories.json, e.g. de or gb-sct.'),
})

const SOURCE_LIST_ERROR = 'Field sources must be a non-empty list of source ids'

export const MergeBody = body({
  sources: z
    .array(z.int({ error: SOURCE_LIST_ERROR }), { error: SOURCE_LIST_ERROR })
    .min(1, SOURCE_LIST_ERROR)
    .describe('Ids of the sources to merge into the target. None may be the target or a tombstone.'),
})

export const MoveBody = body({ source: SourceRef.describe('Id of the source to move the item onto.') })

const CompanyRef = z
  .string({ error: 'Field company must be a HubSpot company id' })
  .trim()
  .regex(/^\d+$/, 'Field company must be a HubSpot company id')
  .describe('HubSpot company id (digits only), as returned by the company lookup.')

const NOTE_ERROR = 'Field note must be a string'

const RequestedOn = z.iso.date({ error: 'Field requested_on must be a date (YYYY-MM-DD)' })

export const SignalUrl = z.url({ protocol: /^https?$/, error: 'Field url must be an http(s) URL' })
const SIGNAL_URL_HINT =
  'Link to where the customer asked: a HubSpot ticket, an email thread, a meeting note. Use the same canonical ' +
  'URL every time, since listing signals by url matches it exactly.'

export const SignalBody = body({
  source: SourceRef.describe('Id of the requested source.'),
  company: CompanyRef,
  note: z
    .string({ error: NOTE_ERROR })
    .nullish()
    .transform((note) => note?.trim() || null)
    .describe('Short note on the request, e.g. the customer\'s wording. Empty notes are stored as null.'),
  url: SignalUrl.nullish().describe(SIGNAL_URL_HINT),
  requested_on: RequestedOn.nullish().describe(
    'Date the customer asked for the source (YYYY-MM-DD). Defaults to today.',
  ),
})

export const SignalChangesBody = body({
  source: SourceRef.optional().describe('Id of the source the request was really for.'),
  company: CompanyRef.optional(),
  note: z
    .string({ error: NOTE_ERROR })
    .nullable()
    .optional()
    .describe('Short note on the request, e.g. the customer\'s wording. An empty note or null clears it.'),
  url: SignalUrl.nullable().optional().describe(`${SIGNAL_URL_HINT} null clears it.`),
  requested_on: RequestedOn.optional().describe('Date the customer asked for the source (YYYY-MM-DD).'),
})
  .refine((changes) => Object.values(changes).some((value) => value !== undefined), {
    error: 'Body must set at least one of source, company, note, url, requested_on',
  })
  .describe('The fields to change; at least one is required, and fields left out stay as they are.')

export const ErrorBody = z
  .object({ error: z.string().describe('Human-readable error message.') })
  .meta({ id: 'Error', description: 'Body of every non-2xx response.' })

export const SourceStatus = z.enum(['live', 'deprecated', 'pending', 'closed', 'untracked']).meta({
  id: 'SourceStatus',
  description:
    'Derived from the source\'s links, first match wins: live (a linked dataset is not deprecated), ' +
    'deprecated (all linked datasets are deprecated), pending (no dataset, an open issue), ' +
    'closed (no dataset, all issues closed), untracked (no dataset and no issue).',
})

export const SourceSummary = z
  .object({
    id: z.int(),
    name: z.string(),
    status: SourceStatus,
    stub: Stub,
    score: z.number().optional().describe('Match score between 0 and 1; only on lookup and similar results.'),
    signals: z.int().describe('Number of customer signals recorded on the source.'),
    datasets: z.array(z.string()).describe('Names of the linked catalog datasets.'),
    issues: z
      .array(
        z.object({
          number: z.int(),
          title: z.string(),
          state: z.string().describe('GitHub issue state: open or closed.'),
          url: z.string(),
        }),
      )
      .describe('Linked planning issues.'),
  })
  .meta({ id: 'SourceSummary', description: 'A source with its linked datasets and issues.' })
export type SourceSummary = z.infer<typeof SourceSummary>

export const Company = z
  .object({
    id: z.string().describe('HubSpot company id.'),
    name: z.string().nullable(),
    domain: z.string().nullable(),
  })
  .meta({ id: 'Company', description: 'A HubSpot company, from the local cache.' })
export type Company = z.infer<typeof Company>

const TextFilter = z.string().trim().min(1).optional()

/** Read a query parameter that may be repeated, as a list of its non-empty values. */
function repeated() {
  return z.preprocess(
    (value) => [value ?? []].flat(),
    z.array(z.string()).transform((values) => values.map((v) => v.trim()).filter(Boolean)),
  )
}

export const SourceListQuery = z.object({
  status: z
    .preprocess((value) => [value].flat(), z.array(SourceStatus))
    .default([])
    .describe('Only sources with this status; repeat it to match any of several.'),
  stub: z
    .stringbool({ error: 'Parameter stub must be true or false' })
    .optional()
    .describe('Only stubs (true) or only sources that are not stubs (false).'),
  label: repeated()
    .default([])
    .describe(
      'Only sources with a linked issue carrying this GitHub label, e.g. needs:legal; repeat it to match any of several.',
    ),
  territory: repeated()
    .default([])
    .describe('Only sources published in this territory, by code, e.g. kz; repeat it to match any of several.'),
  q: TextFilter.describe('Free text matched against the search text, like the lookup endpoint.'),
  sort: Sort.optional().describe(
    'Order of the list: name, signals, published or updated; prefix with - for descending. ' +
      'Empty values sort last. Defaults to relevance with q, otherwise -updated.',
  ),
  limit: Limit,
  offset: Offset,
})
export type SourceListQuery = z.output<typeof SourceListQuery>

const IssueLink = z.object({
  number: z.int(),
  title: z.string(),
  state: z.string().describe('GitHub issue state: open or closed.'),
  labels: z.array(z.string()).describe('GitHub labels; triage and legal assessment live here.'),
  url: z.string(),
})

export const SourceListItem = z
  .object({
    id: z.int(),
    name: z.string(),
    status: SourceStatus,
    stub: Stub,
    signals: z.int().describe('Number of customer signals recorded on the source.'),
    datasets: z.array(z.string()).describe('Names of the linked catalog datasets.'),
    issues: z.array(IssueLink).describe('Linked planning issues.'),
    territories: z.array(z.string()).describe('Codes of the territories that publish the source.'),
    published: Published,
    updated: Timestamp.nullable().describe(
      'Time of the latest recorded change to the source or a source merged into it; null if none was recorded.',
    ),
  })
  .meta({ id: 'SourceListItem', description: 'A source as listed, with counts and links.' })
export type SourceListItem = z.infer<typeof SourceListItem>

export const SourcePage = z
  .object({
    total: z.int().describe('Number of sources matching the filters, across all pages.'),
    limit: z.int(),
    offset: z.int(),
    sources: z.array(SourceListItem),
  })
  .meta({ id: 'SourcePage', description: 'One page of matching sources.' })

export const SourceEvent = z
  .object({
    id: z.int(),
    source_id: z
      .int()
      .describe('The source the change happened on: this source, or one that was later merged into it.'),
    kind: z.enum(EVENT_KINDS),
    actor: z.string().nullable().describe('Email of the user who made the change; null for derived status changes.'),
    at: Timestamp,
    detail: z
      .record(z.string(), z.unknown())
      .describe(
        'Snapshot of what changed, keyed by kind: created {name, stub}; renamed {from, to}; ' +
          'merged_in {source: {id, name}}; merged_away {into: {id, name}}; ' +
          'dataset_linked / dataset_unlinked {dataset, title, from | to: {id, name} | null}; ' +
          'issue_linked / issue_unlinked {number, title, from | to}; ' +
          'signal_added / signal_removed {signal, company: {id, name}}; ' +
          'signal_moved_in / signal_moved_out {signal, company, from | to}; ' +
          'signal_changed {signal, company, changes: {note | url | requested_on | company: {from, to}}}; ' +
          'alias_added / alias_removed {alias}; ' +
          'territory_added / territory_removed {code}; status_changed {from, to}; confirmed {}.',
      ),
  })
  .meta({ id: 'SourceEvent', description: 'One recorded change to a source\'s links or identity.' })
export type SourceEvent = z.infer<typeof SourceEvent>

export const Territory = z
  .object({ code: z.string(), name: z.string().nullable() })
  .meta({ id: 'Territory', description: 'A territory that publishes a source.' })

const SignalUrlOut = z.string().nullable().describe('Link to where the customer asked; null if none was recorded.')

export const SourceDetail = z
  .object({
    source: z.object({
      id: z.int(),
      name: z.string(),
      status: SourceStatus,
      stub: z.boolean(),
      created_at: Timestamp,
      published: Published,
    }),
    issues: z.array(IssueLink.extend({ github_updated_at: Timestamp })),
    datasets: z.array(
      z.object({
        name: z.string(),
        title: z.string(),
        publisher_name: z.string().nullable(),
        deprecated: z.boolean(),
        published_on: z.iso.date().nullable().describe("The catalog's coverage start for the dataset."),
        linked_by: z.string().nullable().describe('Email of the user who linked it; system@gosplan for the sync.'),
        linked_at: Timestamp.nullable(),
      }),
    ),
    signals: z.array(
      z.object({
        id: z.int(),
        company: Company,
        note: z.string().nullable(),
        url: SignalUrlOut,
        requested_on: z.string().describe('Date the customer asked (YYYY-MM-DD).'),
        created_by: z.string().describe('Email of the user who recorded the signal.'),
      }),
    ),
    territories: z.array(Territory),
    aliases: z.array(z.string()),
    merged: z
      .array(z.object({ id: z.int(), name: z.string() }))
      .describe('Tombstones of the sources merged into this one; their ids resolve here.'),
    events: z.array(SourceEvent).describe('History of this source and the sources merged into it, newest first.'),
  })
  .meta({ id: 'SourceDetail', description: 'Everything kontrol knows about a source, with its history.' })
export type SourceDetail = z.infer<typeof SourceDetail>

const StatusList = z
  .preprocess((value) => [value ?? []].flat(), z.array(z.string()))
  .transform((values) => values.filter((v): v is z.infer<typeof SourceStatus> => SourceStatus.safeParse(v).success))
  .catch([])

/** Query parameters of the Customer screen; unknown statuses are dropped. */
export const CustomerViewParams = z.object({
  status: StatusList,
})

const CreatedBy = z.string().describe('Email of the user who recorded the signal.')
const UpdatedBy = z
  .string()
  .nullable()
  .describe('Email of the user who last changed the signal; null if never changed.')
const UpdatedAt = Timestamp.nullable().describe('When the signal was last changed; null if never changed.')

export const Customer = z
  .object({
    id: z.string().describe('HubSpot company id.'),
    name: z.string().nullable(),
    domain: z.string().nullable(),
    signals: z.array(
      z.object({
        id: z.int(),
        note: z.string().nullable(),
        url: SignalUrlOut,
        requested_on: z.string().describe('Date the customer asked (YYYY-MM-DD).'),
        created_by: CreatedBy,
        created_at: Timestamp,
        updated_by: UpdatedBy,
        updated_at: UpdatedAt,
        source: z.object({ id: z.int(), name: z.string(), status: SourceStatus, stub: z.boolean() }),
      }),
    ),
  })
  .meta({ id: 'Customer', description: 'A HubSpot company with every signal recorded for it, newest request first.' })
export type Customer = z.infer<typeof Customer>

export const Signal = z
  .object({
    id: z.int(),
    source: SourceSummary,
    company: Company,
    note: z.string().nullable(),
    url: SignalUrlOut,
    requested_on: z.string().describe('Date the customer asked (YYYY-MM-DD).'),
    created_by: CreatedBy,
    created_at: Timestamp,
    updated_by: UpdatedBy,
    updated_at: UpdatedAt,
  })
  .meta({ id: 'Signal', description: 'A recorded signal, with the source it is on.' })
export type Signal = z.infer<typeof Signal>

export const SignalListQuery = z.object({
  url: TextFilter.describe('Only signals recorded with exactly this URL, e.g. a HubSpot ticket link.'),
  company: z
    .string()
    .trim()
    .regex(/^\d+$/, 'Parameter company must be a HubSpot company id')
    .optional()
    .describe('Only signals of this HubSpot company id.'),
  source: z.coerce
    .number({ error: 'Parameter source must be a source id' })
    .int({ error: 'Parameter source must be a source id' })
    .optional()
    .meta({ type: 'integer', description: "Only signals on this source; a tombstone's id matches its survivor's." }),
  since: z.iso
    .date({ error: 'Parameter since must be a date (YYYY-MM-DD)' })
    .optional()
    .describe('Only signals requested on or after this date (YYYY-MM-DD).'),
  limit: Limit,
  offset: Offset,
})

export const SignalPage = z
  .object({
    total: z.int().describe('Number of signals matching the filters, across all pages.'),
    limit: z.int(),
    offset: z.int(),
    signals: z.array(Signal),
  })
  .meta({ id: 'SignalPage', description: 'One page of matching signals, newest request first.' })
export type SignalPage = z.infer<typeof SignalPage>

export const CustomerDetail = z
  .object({
    company: Company,
    signals: z.array(
      z.object({
        id: z.int(),
        note: z.string().nullable(),
        url: SignalUrlOut,
        requested_on: z.string().describe('Date the customer asked (YYYY-MM-DD).'),
        source: z.object({ id: z.int(), name: z.string(), status: SourceStatus }),
        datasets: z
          .array(z.object({ name: z.string(), url: z.string() }))
          .describe('Published datasets of the source, with their opensanctions.org pages.'),
        issues: z.array(IssueLink.omit({ title: true })).describe('Planning issues of the source.'),
      }),
    ),
  })
  .meta({
    id: 'CustomerDetail',
    description: 'A HubSpot company with every signal recorded for it and where each requested source stands.',
  })
export type CustomerDetail = z.infer<typeof CustomerDetail>

export const UnlinkedDataset = z
  .object({
    name: z.string(),
    title: z.string(),
    publisher_name: z.string().nullable(),
    publisher_country: z.string().nullable(),
    deprecated: z.boolean(),
    first_seen_at: Timestamp.describe('When the sync first saw the dataset in the catalog.'),
    source_id: z.int().describe('Id of the stub source the sync created for the dataset.'),
  })
  .meta({ id: 'UnlinkedDataset', description: 'A catalog dataset whose source is still a stub.' })
export type UnlinkedDataset = z.infer<typeof UnlinkedDataset>

export const UnlinkedQuery = z.object({ limit: Limit, offset: Offset })

export const UnlinkedPage = z
  .object({
    total: z.int().describe('Number of unlinked datasets, across all pages.'),
    limit: z.int(),
    offset: z.int(),
    datasets: z.array(UnlinkedDataset),
  })
  .meta({ id: 'UnlinkedPage', description: 'One page of the catalog linking queue, newest first.' })

export const DeliveredDataset = z
  .object({
    name: z.string(),
    title: z.string(),
    published_on: z.iso.date().describe("The catalog's coverage start for the dataset."),
    source: z.object({ id: z.int(), name: z.string() }),
    signals: z.int().describe('Number of signals recorded on the source.'),
    customers: z
      .array(
        z.object({
          id: z.string().describe('HubSpot company id.'),
          name: z.string().nullable(),
          url: z.string().nullable().describe('Link of the latest signal of this customer that has one.'),
        }),
      )
      .describe('The companies that asked for the source, in the order they first asked.'),
  })
  .meta({ id: 'DeliveredDataset', description: 'A recently published dataset that customers asked for.' })
export type DeliveredDataset = z.infer<typeof DeliveredDataset>

export const DeliveredQuery = z.object({
  days: z.coerce
    .number({ error: 'Parameter days must be an integer from 1 to 365' })
    .int({ error: 'Parameter days must be an integer from 1 to 365' })
    .min(1, 'Parameter days must be an integer from 1 to 365')
    .max(365, 'Parameter days must be an integer from 1 to 365')
    .default(60)
    .meta({ type: 'integer', minimum: 1, maximum: 365, description: 'How many days back to look; defaults to 60.' }),
})

export const SourceFacets = z
  .object({
    statuses: z
      .array(z.object({ status: SourceStatus, count: z.int() }))
      .describe('Number of sources with each status that has any.'),
    labels: z
      .array(z.object({ name: z.string(), count: z.int() }))
      .describe('Number of sources whose issues carry each GitHub label, most used first.'),
    territories: z
      .array(z.object({ code: z.string(), count: z.int() }))
      .describe('Number of sources published in each territory, most used first.'),
    unlinked: z.int().describe('Number of catalog datasets whose source is still a stub.'),
    synced_at: Timestamp.nullable().describe('When the catalog was last synced; null if it never was.'),
  })
  .meta({ id: 'SourceFacets', description: 'Counts over all sources except tombstones, for filtering and triage.' })
export type SourceFacets = z.infer<typeof SourceFacets>

export const DatasetDetail = z
  .object({
    name: z.string(),
    title: z.string(),
    publisher_name: z.string().nullable(),
    publisher_country: z.string().nullable(),
    url: z.string().nullable().describe("The dataset's upstream URL from the catalog."),
    deprecated: z.boolean(),
    published_on: z.iso.date().nullable().describe("The catalog's coverage start for the dataset."),
    source: SourceSummary.nullable().describe('The source the dataset is linked to; null until the next sync.'),
  })
  .meta({ id: 'DatasetDetail', description: 'A catalog dataset and the source it is linked to.' })
export type DatasetDetail = z.infer<typeof DatasetDetail>

export const IssueDetail = z
  .object({
    ...IssueLink.shape,
    source: SourceSummary.nullable().describe('The source the issue is linked to; null until the next sync.'),
  })
  .meta({ id: 'IssueDetail', description: 'A planning issue and the source it is linked to.' })
export type IssueDetail = z.infer<typeof IssueDetail>

export const SyncResult = z
  .object({
    datasets: z.int().describe('Catalog source datasets seen.'),
    issues: z.int().describe('Planning issues seen.'),
    created: z
      .object({ datasets: z.int(), issues: z.int() })
      .describe('Sources created for previously unlinked datasets (as stubs) and issues.'),
  })
  .meta({ id: 'SyncResult' })

/** Parse input with a schema, throwing an `ApiError` that lists what is wrong with it. */
export function parse<T extends z.ZodType>(schema: T, value: unknown): z.output<T> {
  const result = schema.safeParse(value)
  if (result.success) return result.data
  throw new ApiError([...new Set(result.error.issues.map((i) => i.message))].join('; '))
}

/** Parse a JSON request body with a schema. */
export async function parseBody<T extends z.ZodType>(request: Request, schema: T): Promise<z.output<T>> {
  return parse(schema, await request.json().catch(() => null))
}

/** Parse query parameters with a schema; a repeated parameter becomes a list. */
export function parseQuery<T extends z.ZodType>(params: URLSearchParams, schema: T): z.output<T> {
  const values = Object.fromEntries(
    [...new Set(params.keys())].map((key) => {
      const all = params.getAll(key)
      return [key, all.length > 1 ? all : all[0]]
    }),
  )
  return parse(schema, values)
}
